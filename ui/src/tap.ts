// Live tap engine: copies the messages flowing to an exchange or queue without touching its consumers.
// A temporary queue orca.tap.<hex> gets the same bindings as the target and is drained with the
// Management API get (ack_requeue_false). The broker deletes it on its own after 60 s without a get
// (x-expires), so a crashed worker leaves nothing behind. Worker only; the broker calls come in
// through TapApi so tests can stand in for it.
import type { Config } from './model'
import type { PeekMessage } from './actions'
import type { TapTarget, TapStartResult, TapMessage, TapPollResult, TapInfo } from './protocol-tap'
import {
  getVhost, setVhostTracing,
  ApiError, getExchange, listExchangeBindings, listQueueBindings, declareQueue, bindQueue, getMessages, getQueue, deleteQueue,
  type PeekedMessage
} from './client'
import { fitMessages, looksTruncated } from './message-tools'

export const MAX_TAPS = 3
export const DEFAULT_TAP_POLL = 50
export const MAX_TAP_POLL = 200
export const TAP_TRUNCATE = 50_000
/** Payload bytes one poll answer aims for (Orca caps an answer at 1 MiB). */
export const TAP_PAYLOAD_BUDGET = 640 * 1024
export const TAP_IDLE_MS = 10 * 60_000
export const TAP_QUEUE_PREFIX = 'orca.tap.'
export const TAP_ARGUMENTS: Record<string, unknown> = {
  'x-expires': 60_000,
  'x-max-length': 1000,
  'x-overflow': 'drop-head',
  'x-queue-type': 'classic'
}

export type TapErrorCode = 'not_permitted' | 'unsupported' | 'limit' | 'not_found' | 'invalid_params'
export const tapError = (code: TapErrorCode, message: string) => Object.assign(new Error(message), { code })

type Binding = { source: string; routingKey: string; arguments: Record<string, unknown> }

/** The broker calls a tap needs; `clientApi` makes the real one. */
export type TapApi = {
  exchange: (vhost: string, name: string) => Promise<Record<string, unknown> | null>
  exchangeBindings: (vhost: string, name: string) => Promise<Record<string, unknown>[]>
  queueBindings: (vhost: string, name: string) => Promise<Record<string, unknown>[]>
  declare: (vhost: string, name: string, args: Record<string, unknown>, durable: boolean) => Promise<void>
  bind: (vhost: string, exchange: string, queue: string, routingKey: string, args: Record<string, unknown>) => Promise<void>
  get: (vhost: string, queue: string, count: number, truncate: number) => Promise<PeekedMessage[]>
  queue: (vhost: string, name: string) => Promise<Record<string, unknown> | null>
  remove: (vhost: string, name: string) => Promise<void>
  /** The vhost's tracing flag (firehose mode only). */
  tracing: (vhost: string) => Promise<boolean>
  setTracing: (vhost: string, on: boolean) => Promise<void>
}

export function clientApi(c: Config, p: string): TapApi {
  return {
    exchange: (vhost, name) => getExchange(c, p, vhost, name),
    exchangeBindings: (vhost, name) => listExchangeBindings(c, p, vhost, name),
    queueBindings: (vhost, name) => listQueueBindings(c, p, vhost, name),
    declare: (vhost, name, args, durable) => declareQueue(c, p, vhost, name, { durable, auto_delete: false, arguments: args }),
    bind: (vhost, exchange, queue, routingKey, args) => bindQueue(c, p, vhost, exchange, queue, routingKey, args),
    get: (vhost, queue, count, truncate) => getMessages(c, p, vhost, queue, count, false, { max: MAX_TAP_POLL, truncate }),
    queue: (vhost, name) => getQueue(c, p, vhost, name),
    remove: (vhost, name) => deleteQueue(c, p, vhost, name),
    tracing: async vhost => (await getVhost(c, p, vhost)).tracing === true,
    setTracing: (vhost, on) => setVhostTracing(c, p, vhost, on)
  }
}

const str = (v: unknown) => typeof v === 'string' ? v : ''
const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : 0
const obj = (v: unknown): Record<string, unknown> => v && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : {}
const is404 = (e: unknown) => e instanceof ApiError && e.status === 404
const randomHex = () => Array.from(crypto.getRandomValues(new Uint8Array(4)), b => b.toString(16).padStart(2, '0')).join('')
const isDefaultExchange = (name: string) => name === '' || name === 'amq.default'
const hasHeaderMatch = (args: Record<string, unknown>) => Object.keys(args).some(k => !k.startsWith('x-'))

function dedupe(bindings: Binding[]): Binding[] {
  const seen = new Set<string>()
  return bindings.filter(b => {
    const key = JSON.stringify([b.source, b.routingKey, b.arguments])
    if (seen.has(key)) return false
    seen.add(key)
    return true
  })
}

/** A headers-exchange match given as JSON in the routing-key box: needs at least one header besides x-*. */
function headerPattern(text: string | undefined): Record<string, unknown> | null {
  if (!text?.trim()) return null
  let parsed: unknown
  try { parsed = JSON.parse(text) } catch { return null }
  const args = obj(parsed)
  return hasHeaderMatch(args) ? args : null
}

/**
 * The bindings that copy what reaches the target. Exchange: the given routing key, else what the
 * exchange type routes (# for topic, '' for fanout, the existing binding keys for direct and other
 * types, the existing binding arguments for headers). Queue: every binding of the queue except the
 * default exchange's.
 */
export async function tapBindings(api: TapApi, target: TapTarget): Promise<Binding[]> {
  const vhost = target.vhost
  if (target.exchange !== undefined) {
    const exchange = target.exchange
    if (isDefaultExchange(exchange)) {
      throw tapError('unsupported', 'The default exchange cannot be tapped: it delivers by queue name and accepts no extra bindings. Read the queue with Get messages instead, have producers publish through a named exchange bound to the queue, or use firehose mode, which turns on tracing for this vhost while the tap runs.')
    }
    const info = await api.exchange(vhost, exchange)
    const type = str(info?.type)
    const key = target.routingKey
    const existing = async () => (await api.exchangeBindings(vhost, exchange)).map(b => ({ source: exchange, routingKey: str(b.routing_key), arguments: obj(b.arguments) }))
    if (type === 'headers') {
      const pattern = headerPattern(key)
      if (pattern) return [{ source: exchange, routingKey: '', arguments: pattern }]
      if (key?.trim()) throw tapError('unsupported', 'For a headers exchange, give the match as JSON, e.g. {"x-match":"any","type":"order"}, or leave it empty to copy the existing bindings.')
      const copied = dedupe((await existing()).map(b => ({ ...b, routingKey: '' }))).filter(b => hasHeaderMatch(b.arguments))
      if (!copied.length) throw tapError('unsupported', `Headers exchange "${exchange}" has no bindings with header patterns to copy. Give a match as JSON, e.g. {"x-match":"any","type":"order"}.`)
      return copied
    }
    if (type === 'fanout') return [{ source: exchange, routingKey: '', arguments: {} }]
    if (key !== undefined && key !== '') return [{ source: exchange, routingKey: key, arguments: {} }]
    if (type === 'topic') return [{ source: exchange, routingKey: '#', arguments: {} }]
    const copied = dedupe(await existing())
    if (!copied.length) {
      throw tapError('unsupported', `${type === 'direct' ? 'Direct' : `"${type || 'unknown'}"`} exchange "${exchange}" has no bindings to copy. Give a routing key.`)
    }
    return copied
  }
  const queue = target.queue ?? ''
  const all = await api.queueBindings(vhost, queue)
  const copied = dedupe(all.filter(b => !isDefaultExchange(str(b.source))).map(b => ({ source: str(b.source), routingKey: str(b.routing_key), arguments: obj(b.arguments) })))
  if (!copied.length) {
    throw tapError('unsupported', `Queue "${queue}" only receives messages published straight to it through the default exchange, which accepts no extra bindings, so they cannot be copied. Read it with Get messages instead, have producers publish through a named exchange bound to the queue (the tap then works), or use firehose mode, which turns on tracing for this vhost while the tap runs.`)
  }
  return copied
}

// ---------------------------------------------------------------------------
// Firehose mode: RabbitMQ's tracer republishes every message to amq.rabbitmq.trace with the key
// publish.<exchange> (publish. for the default exchange) and the original routing in its headers.

export const TRACE_EXCHANGE = 'amq.rabbitmq.trace'

/** Which trace messages a firehose tap keeps: all for an exchange, those routed to the queue for a queue. */
export type FirehoseFilter = { queue?: string; routingKey?: string }

/** The trace binding for a target, and the client-side filter its messages need. */
export function firehoseBinding(target: TapTarget): { binding: Binding; filter: FirehoseFilter } {
  if (target.exchange !== undefined) {
    const exchange = isDefaultExchange(target.exchange) ? '' : target.exchange
    const key = target.routingKey
    return { binding: { source: TRACE_EXCHANGE, routingKey: `publish.${exchange}`, arguments: {} }, filter: key ? { routingKey: key } : {} }
  }
  // A queue that needs firehose is fed by the default exchange, whose trace key is "publish.".
  return { binding: { source: TRACE_EXCHANGE, routingKey: 'publish.', arguments: {} }, filter: { queue: target.queue } }
}

const strings = (v: unknown) => Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : []

/** Whether a trace message passes the filter: routed to the queue, or published with the routing key. */
export function traceMatches(m: PeekedMessage, filter: FirehoseFilter): boolean {
  const headers = obj(obj(m.properties).headers)
  if (filter.queue !== undefined) {
    const routed = strings(headers.routed_queues)
    return routed.length ? routed.includes(filter.queue) : strings(headers.routing_keys).includes(filter.queue)
  }
  if (filter.routingKey !== undefined) return strings(headers.routing_keys).includes(filter.routingKey)
  return true
}

/** A trace message as the original message: exchange, routing key and properties from the trace headers. */
export function fromTraceMessage(m: PeekedMessage, seq: number, now: number): TapMessage {
  const headers = obj(obj(m.properties).headers)
  return toTapMessage({
    ...m,
    exchange: str(headers.exchange_name),
    routing_key: strings(headers.routing_keys)[0] ?? '',
    properties: obj(headers.properties),
    redelivered: false
  }, seq, now)
}

/** One message from /get as the panel sees it. */
export function toTapMessage(m: PeekedMessage, seq: number, now: number): TapMessage {
  const properties = obj(m.properties)
  const stamp = num(properties.timestamp)
  const payloadEncoding = m.payload_encoding === 'base64' ? 'base64' : 'string'
  const payload = str(m.payload)
  const bytes = num(m.payload_bytes)
  return {
    seq,
    // AMQP timestamps are seconds; a producer that wrote milliseconds is taken as is.
    ts: stamp > 0 ? (stamp < 1e11 ? stamp * 1000 : stamp) : now,
    exchange: str(m.exchange), routingKey: str(m.routing_key), redelivered: m.redelivered === true,
    properties, payload, payloadEncoding, bytes,
    truncated: looksTruncated({ payload, encoding: payloadEncoding, bytes })
  }
}

/** The PeekMessage view of a tap message, for the shared filter, cards and export helpers. */
export function tapAsPeek(m: TapMessage): PeekMessage {
  return {
    payload: m.payload, encoding: m.payloadEncoding, bytes: m.bytes, redelivered: m.redelivered, exchange: m.exchange,
    routingKey: m.routingKey, properties: m.properties, remaining: 0, ...(m.truncated ? { payloadTruncated: true } : {})
  }
}

/** Trims payloads so one poll answer stays under Orca's answer cap (see fitMessages). */
function fit(messages: TapMessage[]): TapMessage[] {
  return fitMessages(messages.map(tapAsPeek)).map((p, i) => ({ ...messages[i], payload: p.payload, truncated: messages[i].truncated || p.payloadTruncated === true }))
}

type Tap = {
  info: TapInfo
  api: TapApi
  seq: number
  taken: number
  droppedSeen: number
  busy: boolean
  idle?: ReturnType<typeof setTimeout>
  /** Firehose mode: the vhost's tracing flag before this tap, and the filter for trace messages. */
  firehose?: { previous: boolean; filter: FirehoseFilter }
}

export type TapEngineOptions = {
  now?: () => number
  idleMs?: number
  maxTaps?: number
  random?: () => string
  log?: (message: string) => void
}

export type TapEngine = ReturnType<typeof createTapEngine>

export function createTapEngine(options: TapEngineOptions = {}) {
  const now = options.now ?? Date.now
  const idleMs = options.idleMs ?? TAP_IDLE_MS
  const maxTaps = options.maxTaps ?? MAX_TAPS
  const random = options.random ?? randomHex
  const taps = new Map<string, Tap>()
  let starting = 0

  function touch(tap: Tap) {
    clearTimeout(tap.idle)
    tap.idle = setTimeout(() => {
      options.log?.(`Live tap ${tap.info.queue} stopped after ${Math.round(idleMs / 60_000)} min without a poll.`)
      void stop(tap.info.tapId).catch(() => {})
    }, idleMs)
  }
  function forget(tap: Tap) {
    clearTimeout(tap.idle)
    taps.delete(tap.info.tapId)
  }
  const firehoseRunning = (vhost: string) => [...taps.values()].some(t => t.firehose && t.info.vhost === vhost)

  /** Declares the tap queue (classic, transient, self-expiring) and copies the target's bindings. */
  async function start(input: TapTarget, api: TapApi): Promise<TapStartResult> {
    const target = normalizeTarget(input)
    if (taps.size + starting >= maxTaps) throw tapError('limit', `At most ${maxTaps} live taps can run at once; stop one first.`)
    starting++
    try {
      const firehose = target.mode === 'firehose' ? firehoseBinding(target) : null
      let bindings: Binding[]
      try { bindings = firehose ? [firehose.binding] : await tapBindings(api, target) }
      catch (error) {
        if (is404(error)) throw tapError('not_found', `${target.exchange !== undefined ? `Exchange "${target.exchange}"` : `Queue "${target.queue}"`} was not found in vhost "${target.vhost || '/'}".`)
        throw error
      }
      let tapId = random()
      while (taps.has(tapId)) tapId = random()
      const queue = TAP_QUEUE_PREFIX + tapId
      let previous = false
      if (firehose) {
        // A firehose tap already running on this vhost knows the setting from before any of ours.
        const sibling = [...taps.values()].find(t => t.firehose && t.info.vhost === target.vhost)
        previous = sibling?.firehose ? sibling.firehose.previous : await api.tracing(target.vhost)
        if (!sibling && !previous) await api.setTracing(target.vhost, true)
      }
      const undoTracing = async () => {
        if (firehose && !previous && !firehoseRunning(target.vhost)) await api.setTracing(target.vhost, false).catch(() => {})
      }
      try { await declareTapQueue(api, target.vhost, queue) }
      catch (error) { await undoTracing(); throw error }
      try {
        for (const b of bindings) await api.bind(target.vhost, b.source, queue, b.routingKey, b.arguments)
      } catch (error) {
        await api.remove(target.vhost, queue).catch(() => {})
        await undoTracing()
        throw error
      }
      const info: TapInfo = {
        vhost: target.vhost, tapId, queue, startedAt: now(),
        ...(target.exchange !== undefined ? { exchange: target.exchange } : { targetQueue: target.queue }),
        ...(target.routingKey !== undefined ? { routingKey: target.routingKey } : {}),
        ...(firehose ? { mode: 'firehose' as const } : {})
      }
      const tap: Tap = { info, api, seq: 0, taken: 0, droppedSeen: 0, busy: false, ...(firehose ? { firehose: { previous, filter: firehose.filter } } : {}) }
      taps.set(tapId, tap)
      touch(tap)
      return { tapId, queue, bindings: bindings.length }
    } finally {
      starting--
    }
  }

  /** Takes what the tap queue holds (it is the tap's own copy, so it is removed). */
  async function poll(tapId: string, max?: number): Promise<TapPollResult> {
    const tap = taps.get(tapId)
    if (!tap) throw tapError('not_found', `Live tap ${tapId} is not running (it was stopped or expired).`)
    touch(tap)
    if (tap.busy) return { messages: [], dropped: 0, active: true }
    tap.busy = true
    try {
      const count = Math.max(1, Math.min(MAX_TAP_POLL, Math.floor(typeof max === 'number' && Number.isFinite(max) ? max : DEFAULT_TAP_POLL)))
      const truncate = Math.min(TAP_TRUNCATE, Math.max(512, Math.floor(TAP_PAYLOAD_BUDGET / count)))
      let raw: PeekedMessage[]
      try { raw = await tap.api.get(tap.info.vhost, tap.info.queue, count, truncate) }
      catch (error) {
        if (!is404(error)) throw error
        forget(tap)
        return { messages: [], dropped: 0, active: false }
      }
      const at = now()
      const fh = tap.firehose
      const kept = fh ? raw.filter(m => traceMatches(m, fh.filter)) : raw
      const messages = fit(kept.map(m => fh ? fromTraceMessage(m, ++tap.seq, at) : toTapMessage(m, ++tap.seq, at)))
      tap.taken += raw.length
      const remaining = num(raw.at(-1)?.message_count)
      const dropped = raw.length >= count || remaining > 0 ? await droppedSince(tap) : 0
      return { messages, dropped, active: true }
    } finally {
      tap.busy = false
    }
  }

  /**
   * Messages x-max-length dropped since the last report, best effort. Checked only when the tap
   * queue has a backlog (only then can it reach its length limit). The stats are a sample
   * (published into the queue minus still in it = taken by us or dropped), possibly seconds old
   * while `taken` is current, so this can only under-count; a later poll catches up.
   */
  async function droppedSince(tap: Tap): Promise<number> {
    const stats = await tap.api.queue(tap.info.vhost, tap.info.queue).catch(() => null)
    if (!stats) return 0
    const published = num(obj(stats.message_stats).publish)
    const estimate = published - num(stats.messages) - tap.taken
    const fresh = Math.max(0, estimate - tap.droppedSeen)
    tap.droppedSeen += fresh
    return fresh
  }

  /** Deletes the tap queue; one already gone is fine. */
  async function stop(tapId: string): Promise<{ ok: true }> {
    const tap = taps.get(tapId)
    if (!tap) return { ok: true }
    forget(tap)
    let failure: Error | null = null
    try { await tap.api.remove(tap.info.vhost, tap.info.queue) }
    catch (error) {
      if (!is404(error)) failure = new Error(`Could not delete ${tap.info.queue} (the broker removes it within 60 s on its own): ${error instanceof Error ? error.message : String(error)}`)
    }
    // Tracing goes back off only if this plugin turned it on and no other firehose tap still needs it.
    if (tap.firehose && !tap.firehose.previous && !firehoseRunning(tap.info.vhost)) {
      try { await tap.api.setTracing(tap.info.vhost, false) }
      catch (error) { failure ??= new Error(`Could not turn tracing off for vhost "${tap.info.vhost || '/'}"; turn it off in the Admin tab: ${error instanceof Error ? error.message : String(error)}`) }
    }
    if (failure) throw failure
    return { ok: true }
  }

  const list = (): { taps: TapInfo[] } => ({ taps: [...taps.values()].map(t => ({ ...t.info })) })

  /** Stops every tap (worker deactivate, profile switch). */
  async function stopAll(): Promise<void> {
    await Promise.allSettled([...taps.keys()].map(id => stop(id)))
  }

  return { start, poll, stop, stopAll, list, size: () => taps.size }
}

/** The worker's taps: the panel handlers, the MCP tool and deactivate share them. */
export const defaultTapEngine = createTapEngine()

async function declareTapQueue(api: TapApi, vhost: string, queue: string): Promise<void> {
  // Transient with a marker argument first; a broker that rejects the marker gets the plain
  // arguments, and one that refuses transient non-exclusive queues (deprecated in RabbitMQ 4) a
  // durable queue: x-expires removes it either way.
  const attempts: [Record<string, unknown>, boolean][] = [[{ ...TAP_ARGUMENTS, 'x-orca-tap': true }, false], [TAP_ARGUMENTS, false], [TAP_ARGUMENTS, true]]
  for (let i = 0; ; i++) {
    try { return await api.declare(vhost, queue, attempts[i][0], attempts[i][1]) }
    catch (error) {
      const refused = error instanceof ApiError && (error.status === 400 || error.status === 406)
      if (!refused || i === attempts.length - 1) throw error
    }
  }
}

const invalid = (message: string) => tapError('invalid_params', message)

/** Checks a TapTarget: a vhost and exactly one of exchange / queue. */
export function normalizeTarget(input: unknown): TapTarget {
  const t = obj(input)
  if (typeof t.vhost !== 'string') throw invalid('vhost must be a string.')
  const hasExchange = t.exchange !== undefined && t.exchange !== null
  const hasQueue = t.queue !== undefined && t.queue !== null
  if (hasExchange === hasQueue) throw invalid('Give exactly one of exchange or queue.')
  if (t.routingKey !== undefined && t.routingKey !== null && typeof t.routingKey !== 'string') throw invalid('routingKey must be a string.')
  const routingKey = typeof t.routingKey === 'string' ? t.routingKey : undefined
  if (t.mode !== undefined && t.mode !== null && t.mode !== 'binding' && t.mode !== 'firehose') throw invalid("mode must be 'binding' or 'firehose'.")
  if (t.mode === 'firehose' && t.confirmFirehose !== true) throw invalid('Firehose needs confirmation: it turns on tracing for the whole vhost and slows publishing while on.')
  const mode = t.mode === 'firehose' ? { mode: 'firehose' as const, confirmFirehose: true } : {}
  if (hasExchange) {
    if (typeof t.exchange !== 'string') throw invalid('exchange must be a string.')
    return { vhost: t.vhost, exchange: t.exchange, ...(routingKey !== undefined ? { routingKey } : {}), ...mode }
  }
  if (typeof t.queue !== 'string' || !t.queue.trim()) throw invalid('queue must be a non-empty string.')
  if (t.queue.startsWith(TAP_QUEUE_PREFIX)) throw tapError('unsupported', 'That queue is a live tap itself.')
  return { vhost: t.vhost, queue: t.queue, ...mode }
}
