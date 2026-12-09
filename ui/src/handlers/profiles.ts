// Broker profiles in the worker: which profile is active (saved, Default, or one detected from the
// focused workspace's .env files), its password, and the rmq.profiles.* / rmq.testProfile handlers.
// Pure rules live in src/profiles.ts and src/env-detect.ts. Passwords are never logged or answered.
import type { OrcaWorkerApi } from 'orca/worker'
import { readFile, stat } from 'node:fs/promises'
import { join } from 'node:path'
import '../protocol-profiles'
import type { Config, SnapshotProfile } from '../model'
import type { ProfilesState, SaveProfileInput, SqsTestResult, TestProfileInput, TestProfileResult } from '../protocol-profiles'
import { ENV_FILES, MAX_ENV_BYTES, detectBroker, isLocalWorkspace, mergeEnv, parseDotenv, type EnvVars } from '../env-detect'
import {
  ACTIVE_PROFILE_KEY, DEFAULT_PROFILE_ID, PINNED_PROFILE_KEY, PROFILES_KEY, awsSecretKey, isProdLike, maskUrl, parseProfiles, passwordKey,
  profileKind, resolveProfile, snapshotProfile, validateProfile, workspaceProfileId, type Profile, type ProfileInput, type Resolved, type WorkspaceProfile
} from '../profiles'
import { getOverviewInfo } from '../client'
import { historyKey } from '../history'
import { watchlistKey } from '../watch'

type Code = 'invalid_params' | 'not_permitted' | 'action_failed'
const failure = (code: Code, message: string) => Object.assign(new Error(message), { code })
const message = (error: unknown) => error instanceof Error ? error.message : String(error)

/** A detected profile plus its password, which stays in this worker's memory. */
type Detected = WorkspaceProfile & { password: string }

export type Active = { resolved: Resolved; pinned: boolean; detected: Detected | null }

export type ProfileDeps = {
  /** The worker's settings-derived connection with the active profile applied. */
  connection: () => Promise<{ config: Config; readOnly: boolean; active: Active }>
  /** Polls now and waits for it (status bar, panels, history switch). */
  poll: () => Promise<unknown>
}

/** How long the first poll waits for the startup .env detection, so it starts on the right broker. */
const FIRST_DETECTION_WAIT_MS = 1500

type AwsSecret = { secretAccessKey: string; sessionToken?: string }
type SqsTester = (profile: Profile, secret: AwsSecret | null) => Promise<SqsTestResult>

function awsCredentials(input: Pick<ProfileInput, 'secretAccessKey' | 'sessionToken'>, stored: AwsSecret | null): AwsSecret | null {
  const { secretAccessKey: key, sessionToken: token } = input
  if (key !== undefined && typeof key !== 'string') throw failure('invalid_params', 'secretAccessKey must be a string.')
  if (token !== undefined && typeof token !== 'string') throw failure('invalid_params', 'sessionToken must be a string.')
  const secretAccessKey = key || stored?.secretAccessKey
  const sessionToken = token || stored?.sessionToken
  return secretAccessKey ? { secretAccessKey, ...(sessionToken ? { sessionToken } : {}) } : null
}

export function createProfiles(orca: OrcaWorkerApi) {
  let detected: Detected | null = null
  let lastContext: { workspaceId?: string } | null = null
  let generation = 0
  let deps: ProfileDeps | undefined
  let sqsTester: SqsTester | undefined
  let onChange = () => {}

  async function stored(): Promise<{ profiles: Profile[]; activeId: string; pinned: boolean }> {
    const get = (key: string) => orca.storage.get(key).catch(() => null)
    const [profiles, activeId, pinned] = await Promise.all([get(PROFILES_KEY), get(ACTIVE_PROFILE_KEY), get(PINNED_PROFILE_KEY)])
    return { profiles: parseProfiles(profiles), activeId: typeof activeId === 'string' ? activeId : DEFAULT_PROFILE_ID, pinned: pinned === true }
  }

  async function readEnv(path: string): Promise<{ vars: EnvVars; files: string[] }> {
    const parsed: EnvVars[] = []
    const files: string[] = []
    for (const name of ENV_FILES) {
      const file = join(path, name)
      try {
        const info = await stat(file)
        if (!info.isFile()) continue
        if (info.size > MAX_ENV_BYTES) { orca.log(`Skipped ${name} in ${path}: over ${MAX_ENV_BYTES / 1024} KiB`); continue }
        parsed.push(parseDotenv(await readFile(file, 'utf8')))
        files.push(name)
      } catch (error) {
        if ((error as { code?: string }).code !== 'ENOENT') orca.log(`Could not read ${name} in ${path}: ${(error as { code?: string }).code ?? 'error'}`)
      }
    }
    return { vars: mergeEnv(parsed), files }
  }

  /** Looks up the focused workspace and reads its .env files; null when there is nothing to use. */
  async function detect(context: { workspaceId?: string } | null): Promise<Detected | null> {
    const settings = await orca.settings.get()
    if (settings.autoDetectEnv === false || !context?.workspaceId) return null
    const { workspaces } = await orca.host.call('workspace.list', {})
    const ws = workspaces.find(w => w.id === context.workspaceId)
    if (!ws || !isLocalWorkspace(ws)) return null
    const { vars, files } = await readEnv(ws.path)
    const broker = detectBroker(vars)
    if (!broker) return null
    const name = `Workspace: ${ws.name}`
    return {
      id: workspaceProfileId(broker.url, broker.vhost),
      name,
      url: broker.url,
      username: broker.username,
      vhost: broker.vhost,
      readOnly: isProdLike(name, broker.url),
      workspaceId: ws.id,
      workspaceName: ws.name,
      files,
      source: broker.source,
      password: broker.password
    }
  }

  /** Re-detects for a workspace context; the newest call wins, and a change polls. */
  async function redetect(context: { workspaceId?: string } | null): Promise<void> {
    lastContext = context
    const mine = ++generation
    let next: Detected | null = null
    try { next = await detect(context) }
    catch (error) { orca.log(`Workspace .env detection failed: ${message(error)}`) }
    if (mine !== generation) return
    if (JSON.stringify(next) === JSON.stringify(detected)) return
    detected = next
    orca.log(next ? `Detected RabbitMQ ${maskUrl(next.url)} from ${next.files.join(', ')} (${next.source}) in ${next.workspaceName}` : 'No workspace RabbitMQ profile')
    onChange()
  }

  const subscriptions: { dispose(): void }[] = []
  subscriptions.push(orca.events.on('workspace.changed', ({ context }) => redetect(context)))
  subscriptions.push(orca.settings.onDidChange(() => { void redetect(lastContext) }))
  // At start: Orca also sends the current context to the new subscription; whichever lands last wins.
  const first: Promise<void> = (async () => {
    if (!orca.host.has('workspace.readContext')) return
    try { await redetect(await orca.host.call('workspace.readContext', {})) }
    catch (error) { orca.log(`Workspace context unavailable: ${message(error)}`) }
  })()
  let waited = false

  /** The active profile. The first call waits (briefly) for the startup detection. */
  async function active(): Promise<Active> {
    if (!waited) {
      waited = true
      await Promise.race([first, new Promise(resolve => setTimeout(resolve, FIRST_DETECTION_WAIT_MS))])
    }
    const { profiles, activeId, pinned } = await stored()
    return { resolved: resolveProfile({ profiles, activeId, pinned, detected }), pinned, detected }
  }

  /** The active profile's password, or null when none is stored (the caller falls back as before). */
  async function password(r: Resolved): Promise<string | null> {
    if (r.kind === 'workspace') return (r.profile as Detected).password || null
    return orca.secrets.get(passwordKey(r.profile?.id ?? DEFAULT_PROFILE_ID))
  }

  async function awsSecret(r: Resolved): Promise<AwsSecret | null> {
    if (r.profile?.sqs?.auth !== 'keys') return null
    try {
      const value = await orca.secrets.get(awsSecretKey(r.profile.id))
      if (!value) return null
      const secret = JSON.parse(value)
      return secret && typeof secret === 'object' ? awsCredentials(secret, null) : null
    } catch { return null }
  }

  /** Installs the connection probe for saved and draft SQS profiles. */
  function setSqsTester(test: SqsTester): void { sqsTester = test }

  async function testSqs(profile: Profile, input?: Pick<ProfileInput, 'secretAccessKey' | 'sessionToken'>): Promise<SqsTestResult> {
    if (!sqsTester) return { ok: false, error: 'SQS connection test is unavailable.' }
    const storedSecret = await awsSecret({ kind: 'saved', profile })
    const secret = profile.sqs?.auth === 'keys' ? awsCredentials(input ?? {}, storedSecret) : null
    try {
      const result = await sqsTester(profile, secret)
      if (result.ok) return { ok: true, queues: result.queues }
      if ([secret?.secretAccessKey, secret?.sessionToken].some(value => value && result.error.includes(value))) {
        return { ok: false, error: 'SQS connection test failed.' }
      }
      return { ok: false, error: result.error }
    } catch { return { ok: false, error: 'SQS connection test failed.' } }
  }

  async function current(): Promise<SnapshotProfile> {
    const { config, readOnly, active } = await need().connection()
    return snapshotProfile(active.resolved, config, readOnly, active.pinned, active.detected)
  }

  async function state(): Promise<ProfilesState> {
    const { profiles, activeId, pinned } = await stored()
    const views = await Promise.all(profiles.map(async p => profileKind(p) === 'sqs'
      ? { ...p, hasPassword: false, hasAwsSecret: !!(await awsSecret({ kind: 'saved', profile: p })) }
      : { ...p, hasPassword: !!(await orca.secrets.get(passwordKey(p.id)).catch(() => null)) }))
    return { profiles: views, activeId, pinned, current: await current() }
  }

  function need(): ProfileDeps {
    if (!deps) throw failure('action_failed', 'Profiles are not ready yet.')
    return deps
  }

  /** Registers the handlers; `connection` and `poll` come from the worker. */
  function register(d: ProfileDeps) {
    deps = d
    onChange = () => { void d.poll() }

    orca.panels.handle('rmq.profiles.list', () => state())

    orca.panels.handle('rmq.profiles.save', async (input: SaveProfileInput) => {
      if (!input || typeof input !== 'object') throw failure('invalid_params', 'Give the profile to save.')
      if ('password' in input && input.password !== undefined && typeof input.password !== 'string') throw failure('invalid_params', 'password must be a string.')
      const { profiles, pinned } = await stored()
      const checked = validateProfile(input, profiles)
      if ('error' in checked) throw failure('invalid_params', checked.error)
      const profile = checked.profile
      const next = profiles.some(p => p.id === profile.id) ? profiles.map(p => p.id === profile.id ? profile : p) : [...profiles, profile]
      if (input.kind === 'sqs' && profile.sqs?.auth === 'keys') {
        const secret = awsCredentials(input, await awsSecret({ kind: 'saved', profile }))
        if (secret && (input.secretAccessKey || input.sessionToken)) {
          try { await orca.secrets.set(awsSecretKey(profile.id), JSON.stringify(secret)) }
          catch { throw failure('action_failed', 'Could not store SQS credentials.') }
        }
      }
      await orca.storage.set(PROFILES_KEY, next)
      if (input.kind !== 'sqs' && input.password === '') await orca.secrets.delete(passwordKey(profile.id))
      else if (input.kind !== 'sqs' && input.password !== undefined) await orca.secrets.set(passwordKey(profile.id), input.password)
      if (input.activate) await activate(profile.id, detected ? true : pinned)
      await d.poll()
      return { ...(await state()), id: profile.id }
    })

    orca.panels.handle('rmq.profiles.saveDetected', async input => {
      const found = detected
      if (!found) throw failure('invalid_params', 'No profile was detected from the focused workspace\'s .env files.')
      const { profiles } = await stored()
      let name = typeof input?.name === 'string' && input.name.trim() ? input.name.trim() : found.workspaceName
      if (input?.name === undefined) for (let n = 2; profiles.some(p => p.name.toLowerCase() === name.toLowerCase()); n++) name = `${found.workspaceName} (${n})`
      const checked = validateProfile({ name, url: found.url, username: found.username, vhost: found.vhost, readOnly: found.readOnly }, profiles)
      if ('error' in checked) throw failure('invalid_params', checked.error)
      await orca.storage.set(PROFILES_KEY, [...profiles, checked.profile])
      if (found.password) await orca.secrets.set(passwordKey(checked.profile.id), found.password)
      return { ...(await state()), id: checked.profile.id }
    })

    orca.panels.handle('rmq.profiles.delete', async input => {
      const id = input?.id
      const { profiles, activeId } = await stored()
      if (typeof id !== 'string' || !profiles.some(p => p.id === id)) throw failure('invalid_params', `No saved profile "${String(id)}".`)
      await orca.storage.set(PROFILES_KEY, profiles.filter(p => p.id !== id))
      await orca.secrets.delete(passwordKey(id)).catch(() => {})
      await orca.secrets.delete(awsSecretKey(id)).catch(() => {})
      await Promise.all([orca.storage.delete(historyKey(id)), orca.storage.delete(watchlistKey(id))]).catch(() => {})
      if (activeId === id) await orca.storage.set(ACTIVE_PROFILE_KEY, DEFAULT_PROFILE_ID)
      await d.poll()
      return state()
    })

    orca.panels.handle('rmq.profiles.activate', async input => {
      const id = input?.id
      if (typeof id !== 'string') throw failure('invalid_params', 'id must be a string.')
      if (input.pinned !== undefined && typeof input.pinned !== 'boolean') throw failure('invalid_params', 'pinned must be a boolean.')
      const { profiles, pinned } = await stored()
      if (detected && id === detected.id) await orca.storage.set(PINNED_PROFILE_KEY, false)
      else if (id === DEFAULT_PROFILE_ID || profiles.some(p => p.id === id)) await activate(id, input.pinned ?? (detected ? true : pinned))
      else throw failure('invalid_params', `No profile "${id}".`)
      await d.poll()
      return state()
    })

    orca.panels.handle('rmq.testProfile', async (input: TestProfileInput): Promise<TestProfileResult> => {
      if (!input || typeof input !== 'object') throw failure('invalid_params', 'Give a profile id or url/username.')
      if (input.kind === 'sqs') {
        const profiles = input.id === undefined ? [] : (await stored()).profiles.filter(p => p.id === input.id)
        const name = typeof input.name === 'string' ? input.name.trim() : ''
        const checked = validateProfile({ ...input, name: name || 'Amazon SQS' }, profiles)
        if ('error' in checked) throw failure('invalid_params', checked.error)
        return testSqs(checked.profile, input)
      }
      const { config: base } = await d.connection()
      let target: { url: string; username: string; vhost: string }
      let pw: string | null = null
      if ('url' in input && input.url !== undefined) {
        if (typeof input.url !== 'string' || typeof input.username !== 'string') throw failure('invalid_params', 'url and username must be strings.')
        target = { url: input.url.trim(), username: input.username, vhost: typeof input.vhost === 'string' ? input.vhost : '' }
        if (typeof input.password === 'string' && input.password) pw = input.password
        else if (typeof input.id === 'string') pw = await storedPassword(input.id)
      } else {
        const id = (input as { id?: unknown }).id
        if (typeof id !== 'string') throw failure('invalid_params', 'id must be a string.')
        const found = await profileById(id, base)
        if (!found) throw failure('invalid_params', `No profile "${id}".`)
        if ('kind' in found && found.kind === 'sqs') return testSqs(found)
        target = found
        pw = await storedPassword(id)
      }
      const config = { ...base, ...target }
      const password = pw ?? (config.username === 'guest' ? 'guest' : '')
      try {
        const info = await getOverviewInfo(config, password)
        return { ok: true, url: maskUrl(config.url), cluster: typeof info?.cluster_name === 'string' ? info.cluster_name : null, version: typeof info?.rabbitmq_version === 'string' ? info.rabbitmq_version : null } satisfies TestProfileResult
      } catch (error) {
        return { ok: false, url: maskUrl(config.url), error: message(error) } satisfies TestProfileResult
      }
    })
  }

  async function activate(id: string, pinned: boolean) {
    await orca.storage.set(ACTIVE_PROFILE_KEY, id)
    await orca.storage.set(PINNED_PROFILE_KEY, pinned)
  }

  async function storedPassword(id: string): Promise<string | null> {
    if (detected && id === detected.id) return detected.password || null
    return orca.secrets.get(passwordKey(id)).catch(() => null)
  }

  /** A profile's target by id; Default is the settings. */
  async function profileById(id: string, base: Config): Promise<Profile | Pick<Profile, 'url' | 'username' | 'vhost'> | null> {
    if (detected && id === detected.id) return detected
    if (id === DEFAULT_PROFILE_ID) {
      const s = await orca.settings.get()
      return { url: typeof s.url === 'string' ? s.url : base.url, username: typeof s.username === 'string' ? s.username : base.username, vhost: typeof s.vhost === 'string' ? s.vhost : '' }
    }
    return (await stored()).profiles.find(p => p.id === id) ?? null
  }

  return {
    active,
    password,
    awsSecret,
    setSqsTester,
    register,
    /** Waits for the startup detection (tests, and the first poll). */
    ready: () => first,
    dispose: () => { generation++; for (const s of subscriptions) s.dispose() }
  }
}
