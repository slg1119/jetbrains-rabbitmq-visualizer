// Pure helpers for redrive, message search and publish templates/history.
// Shared by the worker (src/handlers/*) and the panel (src/ui/*); no fetch, no Orca imports.
import type { PayloadEncoding, PeekMessage } from './actions'

// ---------------------------------------------------------------------------
// DLQ redrive

export const MAX_REDRIVE = 10_000
export const REDRIVE_BATCH = 50

export type RedriveCount = number | 'all'
/** SQS: `to` '' means back to each message's source queue, `maxPerSecond` (1–500) caps the move task; count and stripXDeath are ignored. */
export type RedriveRequest = { vhost: string; from: string; to: string; count: RedriveCount; stripXDeath: boolean; maxPerSecond?: number }
export type RedriveResult = {
  /** Messages now in the target queue. */
  moved: number
  /** Messages taken from the source that did not reach the target (they were sent back to the source when possible). */
  failed: number
  /** Of `failed`, how many went back to the source queue. */
  returned: number
  /** 'move-task' (SQS): an AWS message move task was started; `moved` is 0 and progress comes from rmq.moveTasks. */
  method: 'shovel' | 'republish' | 'move-task'
  /** SQS move task handle, for rmq.moveTask.cancel. */
  taskHandle?: string
  /** Why the move stopped early, if it did. */
  error?: string
}
export type RedriveTargetsRequest = { vhost: string; queue: string }
export type RedriveTargets = {
  /** Other queues of the vhost, sorted. */
  queues: string[]
  /** The detected source queue, or null. */
  suggested: string | null
  /** How it was detected. */
  reason: 'dead-letter-routing-key' | 'name' | null
  /** Whether the shovel plugin is enabled (redrive without x-death stripping then runs broker-side). */
  shovel: boolean
}

type QueueInfo = { name: string; vhost?: string; arguments?: unknown }

const DLQ_SUFFIX = /([.\-_](dlq|dlx|dead|dead-letter|deadletter))$/i

/**
 * The queue a DLQ's messages came from: first a queue in the same vhost whose
 * `x-dead-letter-routing-key` argument names this queue, else the name without a DLQ suffix
 * (`jobs.dlq` → `jobs`).
 */
export function detectDlqSource(queues: QueueInfo[], vhost: string, dlq: string): { name: string; reason: 'dead-letter-routing-key' | 'name' } | null {
  const same = queues.filter(q => q.name !== dlq && (q.vhost === undefined || q.vhost === vhost))
  const byKey = same.find(q => {
    const args = q.arguments && typeof q.arguments === 'object' ? q.arguments as Record<string, unknown> : {}
    return args['x-dead-letter-routing-key'] === dlq
  })
  if (byKey) return { name: byKey.name, reason: 'dead-letter-routing-key' }
  const base = dlq.replace(DLQ_SUFFIX, '')
  if (base !== dlq) {
    const byName = same.find(q => q.name === base)
    if (byName) return { name: byName.name, reason: 'name' }
  }
  return null
}

const DEATH_HEADER = /^x-(death|first-death-.+|last-death-.+)$/

/** A copy of message properties without x-death / x-first-death-* / x-last-death-* headers. */
export function stripDeathHeaders(properties: Record<string, unknown>): Record<string, unknown> {
  const headers = properties.headers
  if (!headers || typeof headers !== 'object' || Array.isArray(headers)) return { ...properties }
  const kept = Object.fromEntries(Object.entries(headers as Record<string, unknown>).filter(([key]) => !DEATH_HEADER.test(key)))
  const { headers: _drop, ...rest } = properties
  return Object.keys(kept).length ? { ...rest, headers: kept } : rest
}

export function hasDeathHeaders(properties: Record<string, unknown>): boolean {
  const headers = properties.headers
  return !!headers && typeof headers === 'object' && Object.keys(headers).some(key => DEATH_HEADER.test(key))
}

/** "all" or a whole number 1–10,000 from the count box, or null. */
export function parseRedriveCount(text: string): RedriveCount | null {
  const t = text.trim().toLowerCase()
  if (t === 'all') return 'all'
  if (!/^\d+$/.test(t)) return null
  const n = Number(t)
  return n >= 1 && n <= MAX_REDRIVE ? n : null
}

/** How the panel words a redrive result. */
export function redriveSummary(r: RedriveResult, to: string): { tone: 'success' | 'warning' | 'danger'; text: string } {
  const via = r.method === 'shovel' ? ' (broker-side shovel)' : ''
  const moved = `Moved ${r.moved} message${r.moved === 1 ? '' : 's'} to ${to}${via}.`
  if (!r.failed && !r.error) return { tone: r.moved ? 'success' : 'warning', text: r.moved ? moved : 'No messages to move.' }
  const lost = r.failed - r.returned
  const tail = lost > 0
    ? ` ${lost} message${lost === 1 ? '' : 's'} could not be returned to the source queue.`
    : r.failed ? ` ${r.returned} message${r.returned === 1 ? ' was' : 's were'} returned to the source queue.` : ''
  return { tone: lost > 0 ? 'danger' : 'warning', text: `${moved}${tail}${r.error ? ` Stopped: ${r.error}` : ''}` }
}

// ---------------------------------------------------------------------------
// Message search

// Answer budget (Orca caps a plugin.request answer at 1 MiB)

/** Total JSON size a Get messages / search answer aims to stay under. */
export const ANSWER_BUDGET = 900 * 1024

const jsonBytes = (value: unknown) => new TextEncoder().encode(JSON.stringify(value)).length

/** Whether a payload is already shorter than the message it came from (the server's own truncate). */
export function looksTruncated(m: Pick<PeekMessage, 'payload' | 'encoding' | 'bytes'>): boolean {
  if (m.encoding === 'base64') {
    const clean = m.payload.replace(/\s+/g, '')
    const pad = clean.endsWith('==') ? 2 : clean.endsWith('=') ? 1 : 0
    return Math.floor(clean.length * 3 / 4) - pad < m.bytes
  }
  return new TextEncoder().encode(m.payload).length < m.bytes
}

/**
 * Trims payloads so `{ messages, remaining }` serializes under `budget` bytes. Small payloads stay
 * whole; the space left is shared evenly among the large ones (water-filling). Trimmed messages, and
 * ones the server already cut, get `payloadTruncated: true`; `bytes` keeps the original size.
 */
export function fitMessages(messages: PeekMessage[], budget = ANSWER_BUDGET): PeekMessage[] {
  const marked = messages.map(m => looksTruncated(m) ? { ...m, payloadTruncated: true } : { ...m })
  const sizes = marked.map(m => jsonBytes(m.payload))
  const overhead = jsonBytes({ messages: marked.map(m => ({ ...m, payload: '', payloadTruncated: true })), remaining: Number.MAX_SAFE_INTEGER })
  if (overhead + sizes.reduce((a, b) => a + b, 0) <= budget) return marked
  // Water-fill: visit payloads smallest first; each takes at most an equal share of what is left.
  let left = Math.max(0, budget - overhead)
  const caps = new Array<number>(marked.length)
  const order = marked.map((_, i) => i).sort((a, b) => sizes[a] - sizes[b])
  order.forEach((i, k) => {
    caps[i] = Math.min(sizes[i], Math.floor(left / (order.length - k)))
    left -= caps[i]
  })
  return marked.map((m, i) => caps[i] >= sizes[i] ? m : { ...m, payload: trimPayload(m.payload, m.encoding, caps[i]), payloadTruncated: true })
}

/** The longest prefix whose JSON string (quotes and escapes included) fits in `maxJson` bytes. */
function trimPayload(payload: string, encoding: PayloadEncoding, maxJson: number): string {
  if (maxJson <= 2) return ''
  if (encoding === 'base64') {
    // Plain ASCII, no escapes: keep whole 4-character groups so it still decodes.
    return payload.replace(/\s+/g, '').slice(0, Math.floor((maxJson - 2) / 4) * 4)
  }
  let lo = 0, hi = Math.min(payload.length, maxJson)
  while (lo < hi) {
    const mid = Math.ceil((lo + hi) / 2)
    if (jsonBytes(payload.slice(0, mid)) <= maxJson) lo = mid
    else hi = mid - 1
  }
  // Do not split a surrogate pair.
  const cut = lo > 0 && lo < payload.length && /[\uD800-\uDBFF]/.test(payload[lo - 1]) ? lo - 1 : lo
  return payload.slice(0, cut)
}

// ---------------------------------------------------------------------------

export const MAX_SEARCH_FETCH = 500
/** The worker keeps a search answer under Orca's 1 MiB answer cap by truncating payloads to share this. */
export const SEARCH_PAYLOAD_BUDGET = 640 * 1024

export type SearchFetchRequest = { vhost: string; queue: string; count: number }

export type Matcher = { test: (m: PeekMessage) => boolean; error: string | null; active: boolean }

/** Plain text (case-insensitive substring) or `/regex/flags`. An invalid regex matches everything and says why. */
export function parseQuery(query: string): { kind: 'none' } | { kind: 'text'; text: string } | { kind: 'regex'; regex: RegExp } | { kind: 'error'; error: string } {
  const q = query.trim()
  if (!q) return { kind: 'none' }
  const re = /^\/(.+)\/([a-z]*)$/s.exec(q)
  if (re) {
    try {
      return { kind: 'regex', regex: new RegExp(re[1], re[2].replace(/[gy]/g, '')) }
    } catch (error) {
      return { kind: 'error', error: `Invalid regular expression: ${error instanceof Error ? error.message : String(error)}` }
    }
  }
  return { kind: 'text', text: q.toLowerCase() }
}

/** The text a filter looks at: routing key, exchange, properties, headers and payload (base64 decoded when it is text). */
export function searchText(m: PeekMessage): string {
  const parts = [m.routingKey, m.exchange, JSON.stringify(m.properties ?? {}), m.payload]
  if (m.encoding === 'base64') {
    const decoded = decodeBase64Text(m.payload)
    if (decoded) parts.push(decoded)
  }
  return parts.join('\n')
}

export function messageMatcher(query: string): Matcher {
  const parsed = parseQuery(query)
  switch (parsed.kind) {
    case 'none': return { test: () => true, error: null, active: false }
    case 'error': return { test: () => true, error: parsed.error, active: false }
    case 'text': return { test: m => searchText(m).toLowerCase().includes(parsed.text), error: null, active: true }
    case 'regex': return { test: m => parsed.regex.test(searchText(m)), error: null, active: true }
  }
}

function decodeBase64Text(payload: string): string | null {
  try {
    const binary = atob(payload.replace(/\s+/g, ''))
    const bytes = Uint8Array.from(binary, c => c.charCodeAt(0))
    return new TextDecoder('utf-8', { fatal: true }).decode(bytes)
  } catch {
    return null
  }
}

/** The JSON a panel export saves. */
export function exportMessages(vhost: string, queue: string, messages: PeekMessage[], filter: string, at: number): string {
  return JSON.stringify({
    vhost, queue, exportedAt: new Date(at).toISOString(), ...(filter.trim() ? { filter: filter.trim() } : {}), count: messages.length,
    messages: messages.map(m => ({
      exchange: m.exchange, routingKey: m.routingKey, redelivered: m.redelivered, properties: m.properties,
      payloadBytes: m.bytes, payloadEncoding: m.encoding, payload: m.payload,
      ...(m.payloadTruncated || looksTruncated(m) ? { truncated: true } : {})
    }))
  }, null, 2)
}

export type ReplayMessage = {
  payload: string
  payloadEncoding: PayloadEncoding
  routingKey?: string
  properties?: Record<string, unknown>
  headers?: Record<string, unknown>
}

const exportObject = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === 'object' && !Array.isArray(value)

/** Read an exported message file. Truncated messages cannot be faithfully replayed. */
export function parseExport(json: string): ReplayMessage[] {
  let value: unknown
  try { value = JSON.parse(json) } catch { throw new Error('Invalid message export: invalid JSON.') }
  if (!exportObject(value) || !Array.isArray(value.messages))
    throw new Error('Invalid message export: expected a messages array.')
  return value.messages.map((entry: unknown, index: number) => {
    const invalid = (detail: string) => new Error(`Invalid message export: message ${index + 1} ${detail}.`)
    if (!exportObject(entry)) throw invalid('must be an object')
    if (entry.truncated === true) throw invalid('has a truncated payload')
    if (typeof entry.payload !== 'string') throw invalid('must have a string payload')
    const encoding = entry.payloadEncoding ?? 'string'
    if (encoding !== 'string' && encoding !== 'base64') throw invalid('has an invalid payload encoding')
    if (entry.routingKey !== undefined && typeof entry.routingKey !== 'string') throw invalid('has an invalid routing key')
    if (entry.properties !== undefined && !exportObject(entry.properties)) throw invalid('has invalid properties')
    if (entry.headers !== undefined && !exportObject(entry.headers)) throw invalid('has invalid headers')
    return {
      payload: entry.payload, payloadEncoding: encoding,
      ...(typeof entry.routingKey === 'string' ? { routingKey: entry.routingKey } : {}),
      ...(exportObject(entry.properties) ? { properties: entry.properties } : {}),
      ...(exportObject(entry.headers) ? { headers: entry.headers } : {})
    }
  })
}

/** File-name friendly version of a queue name. */
export function safeFileName(name: string): string {
  return (name.replace(/[^\w.-]+/g, '_').replace(/^_+|_+$/g, '') || 'queue').slice(0, 100)
}

// ---------------------------------------------------------------------------
// Publish templates and history (stored by the panel in persisted atoms)

export type PublishFields = {
  persistent: boolean
  headers: string
  properties: string
  payload: string
  encoding: PayloadEncoding
  routingKey: string
}
export type Template = PublishFields & { name: string; savedAt: number }
export type TemplateStore = Record<string, Template[]>
export type HistoryEntry = PublishFields & { at: number; repeat: number; truncated: boolean }
export type HistoryStore = Record<string, HistoryEntry[]>

export const GLOBAL_SCOPE = 'global'
export const MAX_HISTORY = 20
export const MAX_HISTORY_TARGETS = 50
export const HISTORY_PAYLOAD_BYTES = 8 * 1024
export const MAX_TEMPLATES = 100

export const queueKey = (vhost: string, name: string) => `queue:${vhost}/${name}`
export const exchangeKey = (vhost: string, name: string) => `exchange:${vhost}/${name}`

/** Adds or replaces (same name) a template in one scope; newest first. */
export function saveTemplate(store: TemplateStore, scope: string, name: string, fields: PublishFields, at: number): TemplateStore {
  const clean = name.trim()
  if (!clean) return store
  const rest = (store[scope] ?? []).filter(t => t.name !== clean)
  return { ...store, [scope]: [{ ...pickFields(fields), name: clean, savedAt: at }, ...rest].slice(0, MAX_TEMPLATES) }
}

export function deleteTemplate(store: TemplateStore, scope: string, name: string): TemplateStore {
  const rest = (store[scope] ?? []).filter(t => t.name !== name)
  const next = { ...store }
  if (rest.length) next[scope] = rest
  else delete next[scope]
  return next
}

/** Templates visible for one target: its own, then global ones. Option values are `scope\u0000name`. */
export function templatesFor(store: TemplateStore, target: string): { value: string; label: string; scope: string; template: Template }[] {
  const own = (store[target] ?? []).map(t => ({ value: templateValue(target, t.name), label: t.name, scope: target, template: t }))
  const global = target === GLOBAL_SCOPE ? [] : (store[GLOBAL_SCOPE] ?? []).map(t => ({ value: templateValue(GLOBAL_SCOPE, t.name), label: `${t.name} (global)`, scope: GLOBAL_SCOPE, template: t }))
  return [...own, ...global]
}

export const templateValue = (scope: string, name: string) => `${scope}\u0000${name}`
export function splitTemplateValue(value: string): { scope: string; name: string } | null {
  const at = value.indexOf('\u0000')
  return at < 0 ? null : { scope: value.slice(0, at), name: value.slice(at + 1) }
}

/** Records one publish: newest first, at most 20 per target and 50 targets; payload kept to 8 KiB. */
export function recordPublish(store: HistoryStore, target: string, fields: PublishFields, repeat: number, at: number): HistoryStore {
  const { text, truncated } = truncateUtf8(fields.payload, HISTORY_PAYLOAD_BYTES)
  const entry: HistoryEntry = { ...pickFields(fields), payload: text, at, repeat, truncated }
  const next: HistoryStore = { ...store, [target]: [entry, ...(store[target] ?? [])].slice(0, MAX_HISTORY) }
  const targets = Object.keys(next)
  if (targets.length > MAX_HISTORY_TARGETS) {
    const newest = (k: string) => next[k][0]?.at ?? 0
    for (const k of targets.sort((a, b) => newest(a) - newest(b)).slice(0, targets.length - MAX_HISTORY_TARGETS)) delete next[k]
  }
  return next
}

/** One line of payload for a list: whitespace collapsed, at most 80 characters. */
export function payloadPreview(payload: string, max = 80): string {
  const flat = payload.replace(/\s+/g, ' ').trim()
  if (!flat) return '(empty payload)'
  return flat.length > max ? flat.slice(0, max - 1) + '…' : flat
}

export function truncateUtf8(text: string, maxBytes: number): { text: string; truncated: boolean } {
  const bytes = new TextEncoder().encode(text)
  if (bytes.length <= maxBytes) return { text, truncated: false }
  let cut = maxBytes
  while (cut > 0 && (bytes[cut] & 0xc0) === 0x80) cut--
  return { text: new TextDecoder().decode(bytes.slice(0, cut)), truncated: true }
}

function pickFields(f: PublishFields): PublishFields {
  return { persistent: f.persistent, headers: f.headers, properties: f.properties, payload: f.payload, encoding: f.encoding, routingKey: f.routingKey }
}
