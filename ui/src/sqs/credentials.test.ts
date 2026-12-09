import { assert, test } from 'orca/testing'
import { CredentialError, createCredentialProvider, type AwsEnv, type CredentialErrorCode } from './credentials'

const accessKeyId = 'AKIDEXAMPLE'
const secretAccessKey = 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY'
const sessionToken = 'FQoGZXIvYXdzEXAMPLETOKEN'
const now = Date.parse('2026-12-09T01:02:03Z')
const expiration = '2026-12-09T02:02:03Z'
const temporary = { accessKeyId, secretAccessKey, sessionToken, expiration: Date.parse(expiration) }
const staticProfile = `[dev]\naws_access_key_id=${accessKeyId}\naws_secret_access_key=${secretAccessKey}\naws_session_token=${sessionToken}`
const roleArn = 'arn:aws:iam::123456789012:role/QueueReader'
const role = `[profile oracle]\nrole_arn=${roleArn}\nsource_profile=dev\nregion=us-west-2\nexternal_id=example-id`
const credentialsPath = '/home/example/.aws/credentials'
const configPath = '/home/example/.aws/config'
const stsUrl = 'https://sts.us-west-2.amazonaws.com/'
const ssoUrl = 'https://portal.sso.us-west-2.amazonaws.com/federation/credentials?account_id=123456789012&role_name=Queue+Reader'
const ssoProfile = '[profile dev]\nsso_account_id=123456789012\nsso_role_name=Queue Reader\n'
const ssoToken = 'example-sso-token'
const ssoResponse = JSON.stringify({ roleCredentials: temporary })
const stsResponse = `<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>${accessKeyId}</AccessKeyId><SecretAccessKey>${secretAccessKey}</SecretAccessKey><SessionToken>${sessionToken}</SessionToken><Expiration>${expiration}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`
const processResponse = JSON.stringify({ Version: 1, AccessKeyId: accessKeyId, SecretAccessKey: secretAccessKey, SessionToken: sessionToken, Expiration: expiration })

function fakeAws() {
  const files = new Map<string, string>()
  const responses = new Map<string, { status: number; body: string }>()
  const requests: (Parameters<AwsEnv['fetch']>[1] & { url: string })[] = []
  const reads: string[] = []
  const processes: { command: string; timeoutMs: number }[] = []
  const clock = { now }
  const env: AwsEnv = {
    home: '/home/example', env: {}, now: () => clock.now,
    readFile: async path => {
      reads.push(path)
      return files.get(path) ?? null
    },
    fetch: async (url, init) => {
      requests.push({ url, ...init })
      const response = responses.get(url)
      if (!response) throw new Error('Unexpected fake AWS request')
      return { status: response.status, text: async () => response.body }
    },
    runProcess: async (command, timeoutMs) => {
      processes.push({ command, timeoutMs })
      return processResponse
    },
  }
  const profile = (name = 'dev') => createCredentialProvider({ kind: 'profile', profile: name }, env)
  return { env, files, responses, requests, reads, processes, clock, profile }
}

async function expectCredentialError(result: Promise<unknown>, code: CredentialErrorCode, messagePart?: string) {
  await assert.rejects(result, error => {
    assert.ok(error instanceof CredentialError)
    assert.equal(error.code, code)
    for (const secret of [secretAccessKey, sessionToken, ssoToken, 'private process output']) {
      assert.ok(!error.message.includes(secret), 'The credential error must not disclose a secret')
    }
    if (messagePart) assert.ok(error.message.includes(messagePart))
    return true
  })
}

test('AWS keys source returns the supplied keys and session token without I/O', async () => {
  const { env, requests, reads } = fakeAws()
  const keys = { accessKeyId, secretAccessKey, sessionToken }
  const provider = createCredentialProvider({ kind: 'keys', ...keys }, env)
  assert.deepEqual(await provider.get(), keys)
  assert.deepEqual(reads, [])
  assert.deepEqual(requests, [])
})

test('AWS static profile uses the credentials file and includes the session token', async () => {
  const { env, files, profile } = fakeAws()
  env.env.AWS_SHARED_CREDENTIALS_FILE = '/example/credentials'
  env.env.AWS_CONFIG_FILE = '/example/config'
  files.set('/example/credentials', staticProfile)
  files.set('/example/config', '[profile dev]\nregion=us-west-2\naws_access_key_id=ignored\naws_secret_access_key=ignored')
  const provider = profile()
  assert.deepEqual(await provider.get(), { accessKeyId, secretAccessKey, sessionToken })
  assert.equal(await provider.region(), 'us-west-2')
})

test('AWS region falls back to environment variables and config can supply default keys', async () => {
  const { env, files, profile } = fakeAws()
  files.set(configPath, `[default]\naws_access_key_id=${accessKeyId}\naws_secret_access_key=${secretAccessKey}`)
  env.env.AWS_DEFAULT_REGION = 'us-west-2'
  const provider = profile('default')
  assert.deepEqual(await provider.get(), { accessKeyId, secretAccessKey })
  assert.equal(await provider.region(), 'us-west-2')
  env.env.AWS_REGION = 'us-east-1'
  assert.equal(await provider.region(), 'us-east-1')
  await expectCredentialError(profile('missing').get(), 'not_found')
})

test('AWS AssumeRole signs with source-profile keys, parses XML, and caches the result', async () => {
  const { files, responses, requests, profile } = fakeAws()
  files.set(credentialsPath, staticProfile)
  files.set(configPath, `${role}\nduration_seconds=3600\nrole_session_name=queue-example\ncredential_process=ignored`)
  responses.set(stsUrl, { status: 200, body: stsResponse })
  const provider = profile('oracle')
  assert.deepEqual(await provider.get(), temporary)
  const [request] = requests
  assert.equal(request.method, 'POST')
  assert.match(request.headers.authorization, /Credential=AKIDEXAMPLE\/20261209\/us-west-2\/sts\/aws4_request/)
  assert.equal(request.headers['x-amz-security-token'], sessionToken)
  const body = new URLSearchParams(request.body)
  assert.equal(body.get('Action'), 'AssumeRole')
  assert.equal(body.get('Version'), '2011-06-15')
  assert.equal(body.get('RoleArn'), roleArn)
  assert.equal(body.get('ExternalId'), 'example-id')
  assert.equal(body.get('DurationSeconds'), '3600')
  assert.equal(body.get('RoleSessionName'), 'queue-example')
  assert.deepEqual(await provider.get(), temporary)
  assert.equal(requests.length, 1)
})

test('AWS AssumeRole supports environment credentials and defaults the role session name', async () => {
  const { env, files, responses, requests, profile } = fakeAws()
  files.set(configPath, `[profile dev]\nrole_arn=${roleArn}\ncredential_source=Environment\nsts_regional_endpoints=legacy`)
  Object.assign(env.env, { AWS_ACCESS_KEY_ID: accessKeyId, AWS_SECRET_ACCESS_KEY: secretAccessKey, AWS_SESSION_TOKEN: sessionToken })
  responses.set('https://sts.us-east-1.amazonaws.com/', { status: 200, body: stsResponse })
  assert.deepEqual(await profile().get(), temporary)
  assert.equal(requests[0].headers['x-amz-security-token'], sessionToken)
  assert.equal(new URLSearchParams(requests[0].body).get('RoleSessionName'), `queue-visualizer-${now}`)
})

test('AWS AssumeRole rejects a source profile cycle', async () => {
  const { files, profile } = fakeAws()
  files.set(configPath, `${role}\n[profile dev]\nrole_arn=${roleArn}\nsource_profile=oracle`)
  await expectCredentialError(profile('oracle').get(), 'invalid_config')
})

test('AWS AssumeRole rejects unsupported credential sources', async () => {
  const { files, profile } = fakeAws()
  files.set(configPath, `[profile dev]\nrole_arn=${roleArn}\ncredential_source=Ec2InstanceMetadata`)
  await expectCredentialError(profile().get(), 'not_supported')
})

test('AWS AssumeRole requires MFA and sends the code provided by the callback', async () => {
  const { env, files, responses, requests, profile } = fakeAws()
  const serial = 'arn:aws:iam::123456789012:mfa/Example'
  files.set(configPath, `${role}\nmfa_serial=${serial}`)
  files.set(credentialsPath, staticProfile)
  responses.set(stsUrl, { status: 200, body: stsResponse })
  await expectCredentialError(profile('oracle').get(), 'mfa_required')
  assert.equal(requests.length, 0)
  env.askMfa = async (requestedSerial, name) => {
    assert.equal(requestedSerial, serial)
    assert.equal(name, 'oracle')
    return '123456'
  }
  await profile('oracle').get()
  const body = new URLSearchParams(requests[0].body)
  assert.equal(body.get('SerialNumber'), serial)
  assert.equal(body.get('TokenCode'), '123456')
})

test('AWS AssumeRole reports the STS error code without response text or secrets', async () => {
  const { files, responses, profile } = fakeAws()
  files.set(configPath, role)
  files.set(credentialsPath, staticProfile)
  responses.set(stsUrl, { status: 403, body: `<ErrorResponse><Error><Code>AccessDenied</Code><Message>${secretAccessKey} ${sessionToken}</Message></Error></ErrorResponse>` })
  await expectCredentialError(profile('oracle').get(), 'sts_failed', 'AccessDenied')
  responses.set(stsUrl, { status: 403, body: `<ErrorResponse><Error><Code>${sessionToken}</Code></Error></ErrorResponse>` })
  await expectCredentialError(profile('oracle').get(), 'sts_failed')
})

test('AWS SSO session profiles use the session-name hash and send the bearer header', async () => {
  const { files, responses, requests, reads, profile } = fakeAws()
  const cache = '/home/example/.aws/sso/cache/ee0bfd2552fbd840c02cc48b6e823320543c450f.json'
  files.set(configPath, `${ssoProfile}sso_session=corp\n[sso-session corp]\nsso_start_url=https://example.invalid/start\nsso_region=us-west-2`)
  files.set(cache, JSON.stringify({ accessToken: ssoToken, expiresAt: expiration }))
  responses.set(ssoUrl, { status: 200, body: ssoResponse })
  assert.deepEqual(await profile().get(), temporary)
  assert.ok(reads.includes(cache))
  assert.equal(requests[0].method, 'GET')
  assert.ok(requests[0].headers['x-amz-sso_bearer_token'] === ssoToken)
})

test('AWS legacy SSO profiles use the start-URL hash', async () => {
  const { files, responses, reads, profile } = fakeAws()
  const cache = '/home/example/.aws/sso/cache/1a456e1a50f672d76dbb7e005eadd369d967380a.json'
  files.set(configPath, `${ssoProfile}sso_start_url=https://example.invalid/start\nsso_region=us-west-2`)
  files.set(cache, JSON.stringify({ accessToken: ssoToken, expiresAt: expiration }))
  responses.set(ssoUrl, { status: 200, body: ssoResponse })
  assert.deepEqual(await profile().get(), temporary)
  assert.ok(reads.includes(cache))
})

test('AWS SSO asks the user to log in when the token is missing or expired', async () => {
  const { files, requests, profile } = fakeAws()
  files.set(configPath, `${ssoProfile}sso_start_url=https://example.invalid/start\nsso_region=us-west-2`)
  const provider = profile()
  await expectCredentialError(provider.get(), 'sso_login_required', 'Run: aws sso login --profile dev')
  files.set('/home/example/.aws/sso/cache/1a456e1a50f672d76dbb7e005eadd369d967380a.json',
    JSON.stringify({ accessToken: ssoToken, expiresAt: new Date(now).toISOString() }))
  await expectCredentialError(provider.get(), 'sso_login_required', 'Run: aws sso login --profile dev')
  assert.equal(requests.length, 0)
})

test('AWS credential_process parses version 1 credentials and uses a 30 second timeout', async () => {
  const { files, processes, profile } = fakeAws()
  files.set(configPath, '[profile dev]\ncredential_process=example-credentials --json')
  files.set(credentialsPath, staticProfile)
  assert.deepEqual(await profile().get(), temporary)
  assert.deepEqual(processes, [{ command: 'example-credentials --json', timeoutMs: 30_000 }])
})

test('AWS credential_process errors conceal stdout and process errors', async () => {
  const { env, files, profile } = fakeAws()
  files.set(configPath, '[profile dev]\ncredential_process=example-credentials')
  env.runProcess = async () => `private process output ${secretAccessKey}`
  const provider = profile()
  await expectCredentialError(provider.get(), 'process_failed')
  env.runProcess = async () => { throw new Error(secretAccessKey) }
  await expectCredentialError(provider.get(), 'process_failed')
})

test('AWS credentials refresh within five minutes of expiration and share concurrent fetches', async () => {
  const { files, clock, processes, profile } = fakeAws()
  files.set(configPath, '[profile dev]\ncredential_process=example-credentials')
  const provider = profile()
  await Promise.all([provider.get(), provider.get()])
  assert.equal(processes.length, 1)
  clock.now = temporary.expiration - 300_000
  await provider.get()
  assert.equal(processes.length, 1)
  clock.now++
  await provider.get()
  assert.equal(processes.length, 2)
})
