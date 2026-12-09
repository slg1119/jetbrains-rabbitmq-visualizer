import type { SqsPublishOptions } from './protocol-sqs'
// Pure helpers and request types for the management actions (publish, get, purge, delete, declare, close).
// Shared by the worker and the panel; no fetch, no Orca imports.

export type HeaderValue = string | number | boolean
export type PayloadEncoding = 'string' | 'base64'

export type PublishRequest = {
  vhost: string
  /** '' is the default exchange: the routing key is then the queue name. */
  exchange: string
  routingKey: string
  payload: string
  payloadEncoding?: PayloadEncoding
  contentType?: string
  headers?: Record<string, HeaderValue>
  persistent?: boolean
  /** correlation_id, message_id, reply_to, expiration, priority, type, app_id. */
  properties?: Record<string, string | number>
  /** 1–100 copies, sent one after another. */
  repeat?: number
  /** SQS only: FIFO group and deduplication ids, delay. Ignored by RabbitMQ. */
  sqs?: SqsPublishOptions
}
export type PublishResult = { sent: number; routed: number; unrouted: number }

/** `force` (SQS): peek a queue whose RedrivePolicy could move the messages to its DLQ (see rmq.peekGuard). */
export type PeekRequest = { vhost: string; queue: string; count: number; requeue: boolean; force?: boolean }
export type PeekMessage = {
  payload: string
  encoding: PayloadEncoding
  bytes: number
  redelivered: boolean
  exchange: string
  routingKey: string
  properties: Record<string, unknown>
  /** Messages the server reported left in the queue after this one was taken. */
  remaining: number
  /** The payload shown is shorter than the message (`bytes` is the original size): trimmed to fit one answer. */
  payloadTruncated?: boolean
}
export type PeekResult = { messages: PeekMessage[]; remaining: number }

export type PurgeRequest = { vhost: string; queue: string }
export type DeleteQueueRequest = { vhost: string; queue: string; ifEmpty?: boolean; ifUnused?: boolean }
export type DeclareQueueRequest = {
  vhost: string
  name: string
  durable: boolean
  autoDelete: boolean
  arguments?: Record<string, HeaderValue>
}
export const EXCHANGE_TYPES = ['direct', 'fanout', 'topic', 'headers'] as const
export type ExchangeType = typeof EXCHANGE_TYPES[number]
export type DeclareExchangeRequest = { vhost: string; name: string; type: ExchangeType; durable: boolean; autoDelete: boolean; internal: boolean }
export type DeleteExchangeRequest = { vhost: string; name: string; ifUnused?: boolean }
export type BindingTarget = { vhost: string; source: string; destination: string; destinationType: 'queue' | 'exchange' }
export type BindRequest = BindingTarget & { routingKey: string; arguments?: Record<string, HeaderValue> }
export type UnbindRequest = BindingTarget & { propertiesKey: string }

export function exchangeNameProblem(name: string): string | undefined {
  if (!name.trim()) return 'Name must be a non-empty string.'
  if (utf8Bytes(name) > 255) return 'Exchange name must be at most 255 UTF-8 bytes.'
  if (name.startsWith('amq.')) return 'Exchange names starting with amq. are reserved.'
}

export type CloseConnectionRequest = { name: string }
export type Ok = { ok: true }

/** Orca caps a request input at 64 KiB; leave room for the rest of the JSON. */
export const MAX_PAYLOAD_BYTES = 60 * 1024
export const MAX_REPEAT = 100
export const MAX_PEEK = 100

/** AMQP basic properties the publish form accepts, besides headers and delivery mode. */
export const PROPERTY_KEYS = [
  'content_type',
  'correlation_id',
  'message_id',
  'reply_to',
  'expiration',
  'priority',
  'type',
  'app_id'
] as const

export type Parsed<T> = { values: T; errors: string[] }

/** `true`/`false` become booleans and plain decimal numbers become numbers; anything else stays text. */
export function typedValue(raw: string): HeaderValue {
  if (raw === 'true') return true
  if (raw === 'false') return false
  if (/^-?(0|[1-9]\d*)(\.\d+)?$/.test(raw)) {
    const n = Number(raw)
    if (Number.isFinite(n) && Number.isSafeInteger(Math.trunc(n))) return n
  }
  return raw
}

/**
 * One `key=value` per line. Blank lines and lines starting with `#` are skipped; the first `=` splits,
 * so values may contain `=`. With `typed`, numbers and booleans are parsed.
 */
export function parseKeyValues(text: string, typed = true): Parsed<Record<string, HeaderValue>> {
  const values: Record<string, HeaderValue> = {}
  const errors: string[] = []
  text.split(/\r?\n/).forEach((line, i) => {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) return
    const at = trimmed.indexOf('=')
    const key = at < 0 ? '' : trimmed.slice(0, at).trim()
    if (!key) {
      errors.push(`Line ${i + 1}: expected key=value`)
      return
    }
    if (key in values) errors.push(`Line ${i + 1}: duplicate key "${key}"`)
    const raw = trimmed.slice(at + 1).trim()
    values[key] = typed ? typedValue(raw) : raw
  })
  return { values, errors }
}

/** The properties box: known AMQP properties only; `priority` is a number 0–255. */
export function parseProperties(text: string): Parsed<{ contentType?: string; properties: Record<string, string | number> }> {
  const { values, errors } = parseKeyValues(text, false)
  const properties: Record<string, string | number> = {}
  let contentType: string | undefined
  for (const [key, raw] of Object.entries(values)) {
    const value = String(raw)
    if (!(PROPERTY_KEYS as readonly string[]).includes(key)) {
      errors.push(`Unknown property "${key}" (use ${PROPERTY_KEYS.join(', ')})`)
    } else if (key === 'content_type') {
      if (value) contentType = value
    } else if (key === 'priority') {
      const n = Number(value)
      if (!/^\d+$/.test(value) || n > 255) errors.push('priority must be a whole number 0–255')
      else properties.priority = n
    } else if (key === 'expiration' && !/^\d+$/.test(value)) {
      errors.push('expiration must be milliseconds, such as 60000')
    } else if (value) properties[key] = value
  }
  return { values: { contentType, properties }, errors }
}

export function utf8Bytes(text: string): number {
  return new TextEncoder().encode(text).length
}

export function isJsonContentType(contentType: string | undefined): boolean {
  return !!contentType && /(^|[/+])json(\s*;|$)/i.test(contentType.trim())
}

export function isValidJson(text: string): boolean {
  try {
    JSON.parse(text)
    return true
  } catch {
    return false
  }
}

/** Pretty JSON when a string payload parses as JSON (objects and arrays only), else the payload as is. */
export function prettyPayload(payload: string, encoding: PayloadEncoding): { code: string; json: boolean } {
  if (encoding === 'string') {
    const trimmed = payload.trim()
    if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
      try {
        return { code: JSON.stringify(JSON.parse(trimmed), null, 2), json: true }
      } catch {
        // not JSON
      }
    }
  }
  return { code: payload, json: false }
}

/** A whole number in [min, max] from text, or null. */
export function wholeNumberIn(text: string, min: number, max: number): number | null {
  const t = text.trim()
  if (!/^\d+$/.test(t)) return null
  const n = Number(t)
  return n >= min && n <= max ? n : null
}

export function clamp(value: unknown, min: number, max: number, fallback: number): number {
  const n = typeof value === 'number' && Number.isFinite(value) ? Math.floor(value) : fallback
  return Math.max(min, Math.min(max, n))
}

/** How the panel words a publish result. */
export function publishSummary(r: PublishResult): { tone: 'success' | 'warning'; text: string } {
  if (r.sent === 1) {
    return r.unrouted ? { tone: 'warning', text: 'Message published, but not routed.' } : { tone: 'success', text: 'Message published.' }
  }
  if (!r.unrouted) return { tone: 'success', text: `Published ${r.sent} messages.` }
  return { tone: 'warning', text: `Published ${r.sent} messages, but ${r.unrouted} not routed.` }
}

export type PublishDraft = { headers: string; properties: string; payload: string; encoding: PayloadEncoding; repeat: string }
export type PublishCheck = {
  /** Problems that stop the publish. */
  blockers: string[]
  /** Problems worth a look that do not stop it. */
  warnings: string[]
  headers: Record<string, HeaderValue>
  contentType?: string
  properties: Record<string, string | number>
  repeat: number | null
  bytes: number
  headersInvalid: boolean
  propertiesInvalid: boolean
}

/** Validates the publish form: the panel shows blockers and warnings and sends only when there are no blockers. */
export function checkPublish(d: PublishDraft, exchange: string, routingKey: string): PublishCheck {
  const headers = parseKeyValues(d.headers)
  const props = parseProperties(d.properties)
  const repeat = wholeNumberIn(d.repeat, 1, MAX_REPEAT)
  const bytes = utf8Bytes(d.payload)
  const blockers = [
    ...headers.errors.map(e => 'Headers: ' + e),
    ...props.errors.map(e => 'Properties: ' + e),
    ...(repeat === null ? [`Repeat must be a whole number 1–${MAX_REPEAT}.`] : []),
    ...(bytes > MAX_PAYLOAD_BYTES ? [`Payload is ${(bytes / 1024).toFixed(1)} KiB; the limit is ${MAX_PAYLOAD_BYTES / 1024} KiB.`] : []),
    ...(d.encoding === 'base64' && !/^[A-Za-z0-9+/\s]*={0,2}\s*$/.test(d.payload) ? ['Payload is not valid base64.'] : []),
    ...(!exchange && !routingKey ? ['The default exchange needs a routing key (a queue name).'] : [])
  ]
  const warnings = d.encoding === 'string' && isJsonContentType(props.values.contentType) && d.payload.trim() && !isValidJson(d.payload)
    ? ['content_type is JSON but the payload is not valid JSON; it will be sent as is.'] : []
  return {
    blockers, warnings, headers: headers.values, contentType: props.values.contentType, properties: props.values.properties,
    repeat, bytes, headersInvalid: headers.errors.length > 0, propertiesInvalid: props.errors.length > 0
  }
}
