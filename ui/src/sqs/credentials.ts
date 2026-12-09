import { createHash } from 'node:crypto'
import { join } from 'node:path'
import { parseIni } from './ini'
import { signRequest, type AwsCredentials } from './sigv4'

export type CredentialSource =
  | { kind: 'keys'; accessKeyId: string; secretAccessKey: string; sessionToken?: string }
  | { kind: 'profile'; profile: string }

export type AwsEnv = {
  home: string
  env: Record<string, string | undefined>
  now(): number
  readFile(path: string): Promise<string | null>
  fetch(url: string, init: { method: string; headers: Record<string, string>; body?: string }): Promise<{ status: number; text(): Promise<string> }>
  runProcess(command: string, timeoutMs: number): Promise<string>
  askMfa?(serial: string, profile: string): Promise<string>
}

export type CredentialErrorCode = 'sso_login_required' | 'mfa_required' | 'not_supported' | 'invalid_config' | 'sts_failed' | 'process_failed' | 'not_found'

export class CredentialError extends Error {
  constructor(readonly code: CredentialErrorCode, readonly profile?: string, message: string = code) {
    super(message)
    this.name = 'CredentialError'
  }
}

export type CredentialProvider = { get(): Promise<AwsCredentials>; region(): Promise<string | undefined> }

type Ini = ReturnType<typeof parseIni>
type Profile = Ini[string]
type ProfileFiles = { config: Ini; credentials: Ini }

const refreshWindow = 5 * 60_000

// Keep server-controlled text out of user-visible errors, including malformed Code elements.
const stsErrorCodes = new Set([
  'AccessDenied', 'AccessDeniedException', 'ExpiredToken', 'ExpiredTokenException', 'IncompleteSignature',
  'InternalFailure', 'InvalidAction', 'InvalidClientTokenId', 'InvalidParameterCombination', 'InvalidParameterValue',
  'InvalidSignatureException', 'MalformedPolicyDocument', 'MalformedPolicyDocumentException', 'MissingAuthenticationToken',
  'MissingParameter', 'OptInRequired', 'PackedPolicyTooLarge', 'PackedPolicyTooLargeException',
  'RegionDisabled', 'RegionDisabledException', 'RequestExpired', 'RequestTimeout',
  'ServiceUnavailable', 'SignatureDoesNotMatch', 'Throttling', 'ThrottlingException', 'ValidationError',
])

function asObject(value: unknown): Record<string, unknown> {
  if (typeof value === 'object' && value !== null && !Array.isArray(value)) return value as Record<string, unknown>
  return {}
}

function staticKeys(accessKeyId: unknown, secretAccessKey: unknown, sessionToken?: unknown): AwsCredentials | undefined {
  if (typeof accessKeyId !== 'string' || !accessKeyId || typeof secretAccessKey !== 'string' || !secretAccessKey) return
  if (sessionToken === undefined) return { accessKeyId, secretAccessKey }
  if (typeof sessionToken === 'string') return { accessKeyId, secretAccessKey, sessionToken }
}

function isoTime(value: unknown): number {
  return typeof value === 'string' ? Date.parse(value) : NaN
}

function xmlField(xml: string, tag: string): string | undefined {
  return new RegExp(`<${tag}>([^<]*)</${tag}>`).exec(xml)?.[1].trim()
}

function configSection(name: string): string {
  return name === 'default' ? name : `profile ${name}`
}

function validateRegion(region: string, profile: string): void {
  if (!/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(region)) {
    throw new CredentialError('invalid_config', profile, 'Invalid AWS region')
  }
}

async function readIni(env: AwsEnv, path: string, profile: string): Promise<Ini> {
  try {
    return parseIni(await env.readFile(path) ?? '')
  } catch {
    throw new CredentialError('invalid_config', profile, 'Could not read AWS profile files')
  }
}

function readConfig(env: AwsEnv, profile: string): Promise<Ini> {
  return readIni(env, env.env.AWS_CONFIG_FILE || join(env.home, '.aws', 'config'), profile)
}

async function readProfileFiles(env: AwsEnv, profile: string): Promise<ProfileFiles> {
  const [config, credentials] = await Promise.all([
    readConfig(env, profile),
    readIni(env, env.env.AWS_SHARED_CREDENTIALS_FILE || join(env.home, '.aws', 'credentials'), profile),
  ])
  return { config, credentials }
}

async function fromProcess(env: AwsEnv, name: string, command: string): Promise<AwsCredentials> {
  try {
    const data = asObject(JSON.parse(await env.runProcess(command, 30_000)))
    const keys = staticKeys(data.AccessKeyId, data.SecretAccessKey, data.SessionToken)
    if (data.Version === 1 && keys) {
      if (data.Expiration === undefined) return keys
      const expiration = isoTime(data.Expiration)
      if (Number.isFinite(expiration)) return { ...keys, expiration }
    }
  } catch {
    // Process errors can contain the command, stdout, and stderr.
  }
  throw new CredentialError('process_failed', name, 'AWS credential_process failed')
}

async function fromSso(env: AwsEnv, name: string, profile: Profile, config: Ini): Promise<AwsCredentials> {
  const session = profile.sso_session ? config[`sso-session ${profile.sso_session}`] : profile
  const region = session?.sso_region
  const startUrl = session?.sso_start_url
  const account = profile.sso_account_id
  const role = profile.sso_role_name
  if (!region || !startUrl || !account || !role) {
    throw new CredentialError('invalid_config', name, 'Incomplete AWS SSO profile')
  }
  validateRegion(region, name)

  const loginRequired = new CredentialError('sso_login_required', name, `Run: aws sso login --profile ${name}`)
  const hash = createHash('sha1').update(profile.sso_session || startUrl).digest('hex')
  let token: Record<string, unknown>
  try {
    const contents = await env.readFile(join(env.home, '.aws', 'sso', 'cache', `${hash}.json`))
    token = asObject(JSON.parse(contents ?? '{}'))
  } catch {
    throw loginRequired
  }
  if (typeof token.accessToken !== 'string' || !token.accessToken || !(isoTime(token.expiresAt) > env.now())) {
    throw loginRequired
  }

  const query = new URLSearchParams({ account_id: account, role_name: role })
  const url = `https://portal.sso.${region}.amazonaws.com/federation/credentials?${query}`
  try {
    const response = await env.fetch(url, { method: 'GET', headers: { 'x-amz-sso_bearer_token': token.accessToken } })
    if (response.status === 401) throw loginRequired
    if (response.status >= 200 && response.status < 300) {
      const data = asObject(asObject(JSON.parse(await response.text())).roleCredentials)
      const keys = staticKeys(data.accessKeyId, data.secretAccessKey, data.sessionToken)
      const expiration = data.expiration
      if (keys?.sessionToken && typeof expiration === 'number' && Number.isFinite(expiration)) return { ...keys, expiration }
    }
  } catch (error) {
    if (error === loginRequired) throw error
  }
  throw new CredentialError('invalid_config', name, 'Could not obtain AWS SSO role credentials')
}

async function assumeRole(env: AwsEnv, name: string, profile: Profile, resolveSource: (name: string) => Promise<AwsCredentials>): Promise<AwsCredentials> {
  const region = profile.region || 'us-east-1'
  validateRegion(region, name)
  const serial = profile.mfa_serial
  if (serial && !env.askMfa) throw new CredentialError('mfa_required', name, 'AWS role requires MFA')

  let source: AwsCredentials | undefined
  if (profile.source_profile) {
    source = await resolveSource(profile.source_profile)
  } else if (profile.credential_source === 'Environment') {
    source = staticKeys(env.env.AWS_ACCESS_KEY_ID, env.env.AWS_SECRET_ACCESS_KEY, env.env.AWS_SESSION_TOKEN)
  } else if (profile.credential_source) {
    throw new CredentialError('not_supported', name, 'Unsupported AWS credential source')
  }
  if (!source) throw new CredentialError('invalid_config', name, 'Missing AWS role source credentials')

  const now = env.now()
  const form = new URLSearchParams({
    Action: 'AssumeRole', Version: '2011-06-15', RoleArn: profile.role_arn,
    RoleSessionName: profile.role_session_name || `queue-visualizer-${now}`,
  })
  if (profile.duration_seconds) form.set('DurationSeconds', profile.duration_seconds)
  if (profile.external_id) form.set('ExternalId', profile.external_id)
  if (serial && env.askMfa) {
    let code: string
    try {
      code = await env.askMfa(serial, name)
    } catch {
      throw new CredentialError('mfa_required', name, 'Could not obtain AWS MFA code')
    }
    form.set('SerialNumber', serial)
    form.set('TokenCode', code)
  }

  const url = `https://sts.${region}.amazonaws.com/`
  const body = form.toString()
  let status: number
  let xml: string
  try {
    const headers = signRequest({
      method: 'POST', url, headers: { 'content-type': 'application/x-www-form-urlencoded; charset=utf-8' },
      body, region, service: 'sts', credentials: source, now: new Date(now),
    })
    const response = await env.fetch(url, { method: 'POST', headers, body })
    status = response.status
    xml = await response.text()
  } catch {
    throw new CredentialError('sts_failed', name, 'Could not reach AWS STS')
  }
  if (status < 200 || status >= 300) {
    const code = xmlField(xml, 'Code')
    const message = code && stsErrorCodes.has(code) ? `AWS STS AssumeRole failed (${code})` : 'AWS STS AssumeRole failed'
    throw new CredentialError('sts_failed', name, message)
  }

  const credentials = /<Credentials>([\s\S]*?)<\/Credentials>/.exec(xml)?.[1] ?? ''
  const keys = staticKeys(xmlField(credentials, 'AccessKeyId'), xmlField(credentials, 'SecretAccessKey'), xmlField(credentials, 'SessionToken'))
  const expiration = isoTime(xmlField(credentials, 'Expiration'))
  if (!keys?.sessionToken || !Number.isFinite(expiration)) {
    throw new CredentialError('sts_failed', name, 'Invalid AWS STS credentials response')
  }
  return { ...keys, expiration }
}

async function resolveProfile(env: AwsEnv, name: string, files: ProfileFiles, seen: Set<string>): Promise<AwsCredentials> {
  if (seen.has(name)) throw new CredentialError('invalid_config', name, 'AWS source_profile cycle')
  seen.add(name)
  const config = files.config[configSection(name)] ?? {}
  const shared = files.credentials[name] ?? {}
  const profile: Profile = { ...config, ...shared, region: config.region }
  if (profile.role_arn) return assumeRole(env, name, profile, next => resolveProfile(env, next, files, seen))
  if (profile.sso_session || profile.sso_start_url) return fromSso(env, name, profile, files.config)
  if (profile.credential_process) return fromProcess(env, name, profile.credential_process)
  const keys = staticKeys(shared.aws_access_key_id, shared.aws_secret_access_key, shared.aws_session_token)
    ?? staticKeys(config.aws_access_key_id, config.aws_secret_access_key, config.aws_session_token)
  if (!keys) throw new CredentialError('not_found', name, 'AWS credentials not found')
  return keys
}

export function createCredentialProvider(source: CredentialSource, env: AwsEnv): CredentialProvider {
  const envRegion = () => env.env.AWS_REGION || env.env.AWS_DEFAULT_REGION || undefined
  if (source.kind === 'keys') {
    const { kind: _kind, ...keys } = source
    return { get: async () => keys, region: async () => envRegion() }
  }

  const name = source.profile
  let cached: AwsCredentials | undefined
  let pending: Promise<AwsCredentials> | undefined
  return {
    async get() {
      if (cached && (cached.expiration === undefined || cached.expiration - env.now() >= refreshWindow)) return cached
      pending ??= readProfileFiles(env, name)
        .then(files => resolveProfile(env, name, files, new Set()))
        .then(keys => cached = keys)
        .finally(() => { pending = undefined })
      return pending
    },
    async region() {
      const config = await readConfig(env, name)
      return config[configSection(name)]?.region || envRegion()
    },
  }
}
