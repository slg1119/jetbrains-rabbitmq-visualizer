// Broker profiles: pure helpers shared by the worker (src/worker.ts) and the panel (src/ui/profiles.tsx).
// Saved profiles live in plugin storage under PROFILES_KEY, the chosen one under ACTIVE_PROFILE_KEY,
// each password in secrets under passwordKey(id). With none saved, the settings and the `password`
// secret are the implicit "Default" profile, exactly as before profiles existed.
import { DEFAULT_CONFIG, hostOf, type Config, type SnapshotProfile, type StatusBarState } from './model'
import type { BrokerKind } from './broker/provider'
import type { SqsProfileFields } from './protocol-sqs'

export type { BrokerKind }

export type ProfileTone = 'neutral' | 'accent' | 'success' | 'warning' | 'danger'
export const PROFILE_TONES: readonly ProfileTone[] = ['neutral', 'accent', 'success', 'warning', 'danger']

export type Profile = {
  id: string
  name: string
  url: string
  amqpPort?: number
  username: string
  /** Empty: all virtual hosts. */
  vhost: string
  readOnly: boolean
  tone?: ProfileTone
  kind?: BrokerKind
  sqs?: SqsProfileFields
}

export const profileKind = (p: Pick<Profile, 'kind'> | null | undefined): BrokerKind => p?.kind ?? 'rabbitmq'

/** A profile found in the focused workspace's .env files: never saved, password in worker memory only. */
export type WorkspaceProfile = Profile & { workspaceId: string; workspaceName: string; files: string[]; source: string }

export const DEFAULT_PROFILE_ID = 'default'
export const DEFAULT_PROFILE_NAME = 'Default'
export const PROFILES_KEY = 'profiles'
export const ACTIVE_PROFILE_KEY = 'activeProfile'
export const PINNED_PROFILE_KEY = 'pinnedProfile'
/** Storage keys whose change means the worker must re-resolve the active profile. */
export const PROFILE_STORAGE_KEYS: readonly string[] = [PROFILES_KEY, ACTIVE_PROFILE_KEY, PINNED_PROFILE_KEY]
export const MAX_PROFILES = 50
export const MAX_NAME = 60
/** Transient workspace profile ids start with this; saved ids never do. */
export const WORKSPACE_ID_PREFIX = 'ws-'

const ID_PATTERN = /^[a-z0-9][a-z0-9_-]{0,63}$/
const PROD_PATTERN = /\b(prod|production|prd|live)\b/i

/** Production-looking name or URL: new profiles start read-only. */
export function isProdLike(...texts: (string | undefined)[]): boolean {
  return texts.some(t => !!t && PROD_PATTERN.test(t))
}

/** The secrets key holding a profile's password; the Default profile keeps the original `password`. */
export const passwordKey = (id: string): string => id === DEFAULT_PROFILE_ID ? 'password' : `password:${id}`

/** SQS access-key credentials, stored as JSON in Orca secrets. */
export const awsSecretKey = (id: string): string => `aws:${id}`

export function estimateSqsRequestsPerDay(queueCount: number, pollSeconds: number): number {
  return Math.round((Math.ceil(queueCount / 1000) + queueCount) * 86400 / pollSeconds)
}

/** Removes `user:pass@` from a URL for display. */
export function maskUrl(url: string): string {
  return url.replace(/^([a-z][a-z0-9+.-]*:\/\/)[^@/?#]*@/i, '$1')
}

const isTone = (v: unknown): v is ProfileTone => typeof v === 'string' && (PROFILE_TONES as readonly string[]).includes(v)

function sqsFields(value: unknown): { sqs: SqsProfileFields } | { error: string } {
  if (!value || typeof value !== 'object') return { error: 'Give the SQS profile settings.' }
  const { region, auth, accessKeyId, awsProfile, endpoint, queuePrefix, cloudwatchRates } = value as Record<string, unknown>
  if (typeof region !== 'string' || !/^[a-z]{2}(-[a-z]+)+-\d$/.test(region)) return { error: 'Enter an AWS region such as us-east-1.' }
  if (auth !== 'keys' && auth !== 'profile') return { error: 'Choose Access keys or AWS profile.' }
  const sqs: SqsProfileFields = { region, auth, cloudwatchRates: false }
  if (auth === 'keys') {
    if (typeof accessKeyId !== 'string' || !/^[A-Z0-9]{16,128}$/.test(accessKeyId)) return { error: 'The access key ID needs 16–128 uppercase letters or digits.' }
    sqs.accessKeyId = accessKeyId
  } else {
    if (typeof awsProfile !== 'string' || !/^\S+$/.test(awsProfile)) return { error: 'Enter an AWS profile name without spaces.' }
    sqs.awsProfile = awsProfile
  }
  if (endpoint !== undefined) {
    if (typeof endpoint !== 'string' || !/^https?:\/\/[^\s/]+/i.test(endpoint) || /\s/.test(endpoint)) return { error: 'The endpoint needs http:// or https:// and a host.' }
    try {
      const url = new URL(endpoint)
      if (url.username || url.password) return { error: 'Enter SQS credentials in the access key fields.' }
    } catch { return { error: 'The endpoint needs http:// or https:// and a host.' } }
    sqs.endpoint = endpoint.replace(/\/+$/, '')
  }
  if (queuePrefix !== undefined) {
    if (typeof queuePrefix !== 'string' || queuePrefix.length > 80) return { error: 'The queue name prefix can be up to 80 characters.' }
    if (queuePrefix) sqs.queuePrefix = queuePrefix
  }
  if (cloudwatchRates !== undefined && typeof cloudwatchRates !== 'boolean') return { error: 'CloudWatch rates must be a boolean.' }
  sqs.cloudwatchRates = cloudwatchRates ?? false
  return { sqs }
}

const sqsUrl = (sqs: SqsProfileFields): string => sqs.endpoint ?? `https://sqs.${sqs.region}.amazonaws.com`
export const sqsProfileHost = (sqs: SqsProfileFields): string => sqs.endpoint ? hostOf(maskUrl(sqs.endpoint)) : `sqs · ${sqs.region}`

/** Validates what storage holds: drops malformed entries and duplicate or reserved ids, keeps order. */
export function parseProfiles(value: unknown): Profile[] {
  if (!Array.isArray(value)) return []
  const out: Profile[] = []
  const seen = new Set<string>()
  for (const item of value) {
    if (!item || typeof item !== 'object') continue
    const p = item as Record<string, unknown>
    if (typeof p.id !== 'string' || !ID_PATTERN.test(p.id) || p.id === DEFAULT_PROFILE_ID || p.id.startsWith(WORKSPACE_ID_PREFIX) || seen.has(p.id)) continue
    if (typeof p.name !== 'string' || !p.name.trim() || typeof p.url !== 'string') continue
    const profile: Profile = {
      id: p.id,
      name: p.name.trim().slice(0, MAX_NAME),
      url: p.url,
      username: typeof p.username === 'string' ? p.username : '',
      vhost: typeof p.vhost === 'string' ? p.vhost : '',
      readOnly: p.readOnly === true
    }
    if (p.kind === 'sqs') {
      const checked = sqsFields(p.sqs)
      if ('error' in checked) continue
      Object.assign(profile, { kind: 'sqs', sqs: checked.sqs, url: sqsUrl(checked.sqs), username: '', vhost: '' })
    } else {
      if (p.kind !== undefined && p.kind !== 'rabbitmq') continue
      if (p.kind === 'rabbitmq') profile.kind = p.kind
      if (validPort(p.amqpPort)) profile.amqpPort = p.amqpPort
    }
    if (isTone(p.tone)) profile.tone = p.tone
    seen.add(p.id)
    out.push(profile)
    if (out.length >= MAX_PROFILES) break
  }
  return out
}

/** A new id from the name, unique among `taken`: `local-copy`, `local-copy-2`, … */
export function newProfileId(name: string, taken: readonly string[]): string {
  let base = name.toLowerCase().normalize('NFKD').replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40)
  if (!base || base === DEFAULT_PROFILE_ID || base.startsWith(WORKSPACE_ID_PREFIX)) base = `profile-${base || '1'}`.replace(/-+$/, '')
  let id = base
  for (let n = 2; taken.includes(id); n++) id = `${base}-${n}`
  return id
}

/** The transient profile's id, from the broker it points at, so its history and watchlist follow the broker. */
export function workspaceProfileId(url: string, vhost: string): string {
  const slug = `${hostOf(url)}-${vhost}`.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '')
  return `${WORKSPACE_ID_PREFIX}${slug || 'broker'}`.slice(0, 64)
}

const validPort = (port: unknown): port is number => typeof port === 'number' && Number.isInteger(port) && port >= 1 && port <= 65535

export type ProfileInput = {
  id?: string; name?: unknown; url?: unknown; username?: unknown; vhost?: unknown; readOnly?: unknown; tone?: unknown; amqpPort?: unknown
  kind?: unknown; sqs?: unknown; secretAccessKey?: unknown; sessionToken?: unknown
}

/** Checks a profile from the panel; answers the profile to store or an error message. */
export function validateProfile(input: ProfileInput, existing: readonly Profile[]): { profile: Profile } | { error: string } {
  const name = typeof input.name === 'string' ? input.name.trim() : ''
  if (!name) return { error: 'Give the profile a name.' }
  if (name.length > MAX_NAME) return { error: `The name is over ${MAX_NAME} characters.` }
  if (input.kind !== undefined && input.kind !== 'rabbitmq' && input.kind !== 'sqs') return { error: 'Choose RabbitMQ or Amazon SQS.' }
  let url: string
  let sqs: SqsProfileFields | undefined
  if (input.kind === 'sqs') {
    const checked = sqsFields(input.sqs)
    if ('error' in checked) return checked
    sqs = checked.sqs
    url = sqsUrl(sqs)
  } else {
    url = typeof input.url === 'string' ? input.url.trim().replace(/\/+$/, '') : ''
    if (!/^https?:\/\/[^\s/]+/i.test(url)) return { error: 'The URL needs http:// or https:// and a host (the management port, e.g. 15672).' }
    if (/^[a-z]+:\/\/[^/]*@/i.test(url)) return { error: 'Put the user and password in their own fields, not in the URL.' }
    if (input.username !== undefined && typeof input.username !== 'string') return { error: 'username must be a string.' }
    if (input.vhost !== undefined && typeof input.vhost !== 'string') return { error: 'vhost must be a string.' }
  }
  if (input.tone !== undefined && input.tone !== null && !isTone(input.tone)) return { error: `tone must be one of ${PROFILE_TONES.join(', ')}.` }
  if (!sqs && input.amqpPort !== undefined && !validPort(input.amqpPort)) return { error: 'AMQP port must be a whole number 1–65535.' }
  const id = input.id
  if (id !== undefined && !existing.some(p => p.id === id)) return { error: `No profile "${id}".` }
  if (existing.some(p => p.id !== id && p.name.toLowerCase() === name.toLowerCase())) return { error: `A profile named "${name}" exists.` }
  if (id === undefined && existing.length >= MAX_PROFILES) return { error: `At most ${MAX_PROFILES} profiles.` }
  const profile: Profile = {
    id: id ?? newProfileId(name, existing.map(p => p.id)),
    name,
    url,
    username: !sqs && typeof input.username === 'string' ? input.username.trim() : '',
    vhost: !sqs && typeof input.vhost === 'string' ? input.vhost.trim() : '',
    // New production-looking profiles start read-only unless the panel says otherwise.
    readOnly: typeof input.readOnly === 'boolean' ? input.readOnly : id === undefined && isProdLike(name, sqs?.awsProfile, sqs ? sqs.endpoint : url)
  }
  if (input.kind !== undefined) profile.kind = input.kind
  if (sqs) profile.sqs = sqs
  const port = input.amqpPort ?? existing.find(p => p.id === id)?.amqpPort
  if (!sqs && validPort(port)) profile.amqpPort = port
  if (isTone(input.tone)) profile.tone = input.tone
  return { profile }
}

export type Resolved =
  | { kind: 'default'; profile: null }
  | { kind: 'saved'; profile: Profile }
  | { kind: 'workspace'; profile: WorkspaceProfile }

/**
 * Which profile is in use: a detected workspace profile unless the user pinned one; else the
 * stored active id when it names a saved profile; else Default (the settings).
 */
export function resolveProfile(state: { profiles: readonly Profile[]; activeId: unknown; pinned: boolean; detected: WorkspaceProfile | null }): Resolved {
  if (state.detected && !state.pinned) return { kind: 'workspace', profile: state.detected }
  const saved = state.profiles.find(p => p.id === state.activeId)
  return saved ? { kind: 'saved', profile: saved } : { kind: 'default', profile: null }
}

export const resolvedId = (r: Resolved): string => r.profile?.id ?? DEFAULT_PROFILE_ID

/** Settings-derived config with the profile's url/username/vhost on top. */
export function applyProfile(config: Config, r: Resolved): Config {
  return r.profile ? { ...config, url: r.profile.url, username: r.profile.username, vhost: r.profile.vhost, amqpPort: r.profile.amqpPort } : config
}

/** What the snapshot tells the panel about the profile in use (no password). */
export function snapshotProfile(r: Resolved, config: Config, readOnly: boolean, pinned: boolean, detected: WorkspaceProfile | null): SnapshotProfile {
  return {
    id: resolvedId(r),
    name: r.profile?.name ?? DEFAULT_PROFILE_NAME,
    kind: r.kind,
    url: r.profile?.sqs ? sqsProfileHost(r.profile.sqs) : maskUrl(config.url),
    username: config.username,
    vhost: config.vhost,
    readOnly,
    pinned,
    detected: detected ? { id: detected.id, name: detected.name, url: maskUrl(detected.url), username: detected.username, vhost: detected.vhost, workspace: detected.workspaceName, files: detected.files, source: detected.source } : null
  }
}

/** Prefixes `[name]` to the status bar text and names the profile and URL in the tooltip, unless Default. */
export function withProfileStatus(state: StatusBarState, r: Resolved, url: string): StatusBarState {
  if (!r.profile) return state
  return {
    ...state,
    text: `[${r.profile.name}] ${state.text}`,
    tooltip: `Profile ${r.profile.name} · ${r.profile.sqs ? sqsProfileHost(r.profile.sqs) : maskUrl(url)}\n${state.tooltip}`.slice(0, 256)
  }
}

/** SQS polls every 30 s unless the user changed the shared interval; always clamped to 2–300 s. */
export const SQS_DEFAULT_POLL_SECONDS = 30
export function effectivePollSeconds(kind: BrokerKind, pollSeconds: number): number {
  const seconds = kind === 'sqs' && pollSeconds === DEFAULT_CONFIG.pollSeconds ? SQS_DEFAULT_POLL_SECONDS : pollSeconds
  return Math.max(2, Math.min(300, seconds))
}
