// Pure graph building for the live flow view (src/flow/): producers → exchanges → queues →
// consumers with msg/s on every edge, ranked and truncated to a node budget. No imports: the worker
// (src/handlers/flow.ts) builds with it, the panel reads its types and tests run it directly.
//
// Exact edges come from exchange details (`incoming` per channel, `outgoing` per queue, which RabbitMQ
// fills only with management.rates_mode = detailed). Everything else is estimated from bindings and
// the per-object rates every rates mode has, and marked `estimated`.

export type FlowNodeKind = 'producer' | 'exchange' | 'queue' | 'consumer'
export type FlowEdgeKind = 'publish' | 'route' | 'deliver' | 'deadletter'
export type FlowTone = 'neutral' | 'warning' | 'danger'
export type RatesMode = 'none' | 'basic' | 'detailed' | 'unknown'

export type FlowNode = {
  /** Stable between ticks: `p:<app>`, `x:<vhost>|<name>`, `q:<vhost>|<name>`, `c:<app>`, `more:<kind>`. */
  id: string
  kind: FlowNodeKind
  label: string
  /** Second line: vhost, exchange type, instance count. */
  sub?: string
  /** Queues: messages (ready + unacked). "+N more" queues: their sum. */
  depth?: number
  /** msg/s in: publish (queue, exchange), 0 for producers. */
  rateIn?: number
  /** msg/s out: deliver/get (queue), routed (exchange), published (producer), received (consumer). */
  rateOut?: number
  tone?: FlowTone
  /** Queues: consumers attached. Producer/consumer groups: connections in the group. */
  consumers?: number
  /** Queues that are dead-letter targets (or match the dead-letter regex). */
  dlq?: boolean
  /** Exchanges and queues: their real vhost and name (the tap target). */
  vhost?: string
  name?: string
  /** "+N more" nodes: how many were collapsed. */
  more?: number
  group?: { prefix: string; count: number; members: { id: string; name: string; depth: number; dlq: boolean; tone: FlowTone; shown: boolean }[] }
  groupId?: string
}

export type FlowEdge = {
  from: string
  to: string
  /** msg/s, exact or estimated. */
  rate: number
  kind: FlowEdgeKind
  /** True when the rate is derived (bindings, shares) rather than read per channel/queue. */
  estimated?: boolean
}

export type FlowGraph = {
  ts: number
  /** The vhost read, or null for all vhosts. */
  vhost: string | null
  nodes: FlowNode[]
  edges: FlowEdge[]
  /** Some nodes were collapsed into "+N more" nodes. */
  truncated: boolean
  ratesMode: RatesMode
  /** Some edges came from exchange details (rates_mode detailed). */
  exact: boolean
  /** Shown above the graph (rates off, estimated rates, details capped). */
  notice?: string
  /** Before truncation. */
  totals: { nodes: number; publishRate: number; deliverRate: number }
  /** Management API requests this tick made. */
  requests: number
}

export type FlowRequest = { vhost?: string; maxNodes?: number; groupBy?: 'prefix' | 'none'; expand?: string[] }

// ---------------------------------------------------------------------------
// Normalized input (worker side)

export type FlowQueueIn = {
  vhost: string
  name: string
  messages: number
  ready: number
  unacked: number
  consumers: number
  publishRate: number
  deliverRate: number
  /** `x-dead-letter-exchange`; '' is the default exchange, null when the queue does not dead-letter. */
  dlx: string | null
  dlxKey: string | null
}
export type FlowExchangeIn = { vhost: string; name: string; type: string; internal: boolean; rateIn: number; rateOut: number }
export type FlowBindingIn = { vhost: string; source: string; destination: string; destinationType: 'queue' | 'exchange'; routingKey: string }
export type FlowChannelIn = { name: string; vhost: string; connection: string; publishRate: number }
/** `app` is what groups producers and consumers: client connection_name, else user@host. */
export type FlowConnectionIn = { name: string; app: string }
export type FlowConsumerIn = { vhost: string; queue: string; connection: string; channel: string }
export type FlowDetailIn = {
  vhost: string
  exchange: string
  incoming: { channel: string; connection: string; rate: number }[]
  outgoing: { vhost: string; queue: string; rate: number }[]
}
export type FlowInput = {
  queues: FlowQueueIn[]
  exchanges: FlowExchangeIn[]
  bindings: FlowBindingIn[]
  channels: FlowChannelIn[]
  connections: FlowConnectionIn[]
  consumers: FlowConsumerIn[]
  /** Details of busy exchanges; empty `incoming`/`outgoing` lists are ignored. */
  details: FlowDetailIn[]
  ratesMode: RatesMode
}
export type FlowOptions = {
  vhost: string | null
  maxNodes?: number
  groupBy?: 'prefix' | 'none'
  expand?: string[]
  metric?: 'messages' | 'ready' | 'unacked'
  warnAt?: number
  dangerAt?: number
  dlqPattern?: string
  /** Node ids kept last tick: they stay ahead of equally busy newcomers (no flicker). */
  previous?: readonly string[]
  /** Busy exchanges whose details were not fetched (cap). */
  detailsSkipped?: number
  now?: number
  requests?: number
}

export const DEFAULT_MAX_NODES = 40
export const MIN_MAX_NODES = 8
export const MAX_MAX_NODES = 200
/** Exchange details fetched per tick, busiest first. */
export const MAX_DETAILS = 30
export const DEFAULT_EXCHANGE_LABEL = '(AMQP default)'
export const KIND_ORDER: readonly FlowNodeKind[] = ['producer', 'exchange', 'queue', 'consumer']

type Raw = Record<string, unknown>
const obj = (v: unknown): Raw => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Raw) : {})
const str = (v: unknown) => (typeof v === 'string' ? v : '')
const num = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) && v > 0 ? v : 0)
const arr = (v: unknown): unknown[] => (Array.isArray(v) ? v : [])
const rateOf = (stats: unknown, key: string) => num(obj(obj(stats)[key]).rate)

export function clampMaxNodes(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) return DEFAULT_MAX_NODES
  return Math.max(MIN_MAX_NODES, Math.min(MAX_MAX_NODES, Math.floor(value)))
}

export function parseRatesMode(value: unknown): RatesMode {
  return value === 'none' || value === 'basic' || value === 'detailed' ? value : 'unknown'
}

/** Management API answers → typed input. Unknown shapes become empty values, never throws. */
export function normalizeFlowInput(raw: {
  queues?: unknown
  exchanges?: unknown
  bindings?: unknown
  channels?: unknown
  connections?: unknown
  consumers?: unknown
  details?: unknown
  ratesMode?: unknown
}): FlowInput {
  const queues = arr(raw.queues).map(obj).map(q => {
    const args = obj(q.arguments)
    const dlx = args['x-dead-letter-exchange']
    const key = args['x-dead-letter-routing-key']
    const stats = obj(q.message_stats)
    return {
      vhost: str(q.vhost) || '/',
      name: str(q.name),
      messages: num(q.messages),
      ready: num(q.messages_ready),
      unacked: num(q.messages_unacknowledged),
      consumers: num(q.consumers),
      publishRate: rateOf(stats, 'publish_details'),
      deliverRate: rateOf(stats, 'deliver_get_details'),
      dlx: typeof dlx === 'string' ? dlx : null,
      dlxKey: typeof key === 'string' && key ? key : null
    }
  }).filter(q => q.name)
  const exchanges = arr(raw.exchanges).map(obj).map(e => {
    const stats = obj(e.message_stats)
    return {
      vhost: str(e.vhost) || '/', name: str(e.name), type: str(e.type) || 'direct', internal: e.internal === true,
      rateIn: rateOf(stats, 'publish_in_details'), rateOut: rateOf(stats, 'publish_out_details')
    }
  })
  const bindings = arr(raw.bindings).map(obj).map(b => ({
    vhost: str(b.vhost) || '/', source: str(b.source), destination: str(b.destination),
    destinationType: b.destination_type === 'exchange' ? 'exchange' as const : 'queue' as const,
    routingKey: str(b.routing_key)
  })).filter(b => b.destination)
  const channels = arr(raw.channels).map(obj).map(c => ({
    name: str(c.name), vhost: str(c.vhost) || '/', connection: str(obj(c.connection_details).name),
    publishRate: rateOf(c.message_stats, 'publish_details')
  })).filter(c => c.name)
  const connections = arr(raw.connections).map(obj).map(c => {
    const props = obj(c.client_properties)
    const host = str(c.peer_host)
    const user = str(c.user)
    const app = str(props.connection_name) || (user && host ? `${user}@${host}` : host || user) || str(props.product) || str(c.name)
    return { name: str(c.name), app }
  }).filter(c => c.name)
  const consumers = arr(raw.consumers).map(obj).map(c => {
    const queue = obj(c.queue)
    const channel = obj(c.channel_details)
    return { vhost: str(queue.vhost) || '/', queue: str(queue.name), connection: str(channel.connection_name), channel: str(channel.name) }
  }).filter(c => c.queue)
  const details = arr(raw.details).map(obj).map(d => ({
    vhost: str(d.vhost) || '/',
    exchange: str(d.name),
    incoming: arr(d.incoming).map(obj).map(i => {
      const ch = obj(i.channel_details)
      return { channel: str(ch.name), connection: str(ch.connection_name), rate: rateOf(i.stats, 'publish_details') }
    }).filter(i => i.channel || i.connection),
    outgoing: arr(d.outgoing).map(obj).map(o => {
      const q = obj(o.queue)
      return { vhost: str(q.vhost) || str(d.vhost) || '/', queue: str(q.name), rate: rateOf(o.stats, 'publish_details') }
    }).filter(o => o.queue)
  }))
  return { queues, exchanges, bindings, channels, connections, consumers, details, ratesMode: parseRatesMode(raw.ratesMode) }
}

/** Busy exchanges worth a detail request, busiest first (ties by name, so the cap is stable). */
export function busyExchanges(exchanges: readonly FlowExchangeIn[], cap = MAX_DETAILS): { pick: FlowExchangeIn[]; skipped: number } {
  const busy = exchanges.filter(e => e.rateIn > 0).sort((a, b) => b.rateIn - a.rateIn || keyOf(a.vhost, a.name).localeCompare(keyOf(b.vhost, b.name)))
  return { pick: busy.slice(0, cap), skipped: Math.max(0, busy.length - cap) }
}

// ---------------------------------------------------------------------------
// Graph building

const keyOf = (vhost: string, name: string) => `${vhost}|${name}`
export const exchangeId = (vhost: string, name: string) => `x:${keyOf(vhost, name)}`
export const queueId = (vhost: string, name: string) => `q:${keyOf(vhost, name)}`
export const producerId = (app: string) => `p:${app}`
export const consumerId = (app: string) => `c:${app}`
export const moreId = (kind: FlowNodeKind) => `more:${kind}`
const edgeKey = (from: string, to: string, kind: FlowEdgeKind) => `${from}>${to}>${kind}`

function safeRegExp(source: string | undefined): RegExp | null {
  if (!source || !source.trim()) return null
  try { return new RegExp(source, 'i') } catch { return null }
}

/** AMQP topic match: `*` one word, `#` zero or more. */
export function topicMatches(pattern: string, key: string): boolean {
  const p = pattern.split('.'), k = key.split('.')
  const go = (i: number, j: number): boolean => {
    if (i === p.length) return j === k.length
    if (p[i] === '#') { for (let n = j; n <= k.length; n++) if (go(i + 1, n)) return true; return false }
    if (j === k.length) return false
    return (p[i] === '*' || p[i] === k[j]) && go(i + 1, j + 1)
  }
  return p.length <= 32 && k.length <= 64 ? go(0, 0) : false
}

function bindingMatches(type: string, bindingKey: string, routingKey: string | null): boolean {
  if (routingKey === null) return true // dead-lettered messages keep their own keys: any binding may take them
  if (type === 'fanout' || type === 'headers') return true
  if (type === 'topic') return topicMatches(bindingKey, routingKey)
  return bindingKey === routingKey
}

function queueTone(q: FlowQueueIn, isDlq: boolean, o: FlowOptions): FlowTone {
  const value = o.metric === 'ready' ? q.ready : o.metric === 'unacked' ? q.unacked : q.messages
  if ((o.dangerAt ?? 0) > 0 && value >= (o.dangerAt ?? 0)) return 'danger'
  if ((o.warnAt ?? 0) > 0 && value >= (o.warnAt ?? 0)) return 'warning'
  if (isDlq && q.messages > 0) return 'warning'
  return 'neutral'
}

const round = (n: number) => Math.round(n * 100) / 100

/** Builds, ranks and truncates one tick's graph. Same input → same output, nodes in stable order. */
export function buildFlow(input: FlowInput, options: FlowOptions): FlowGraph {
  const o = { ...options, maxNodes: clampMaxNodes(options.maxNodes) }
  const nodes = new Map<string, FlowNode>()
  const edges = new Map<string, FlowEdge>()
  const ratesOff = input.ratesMode === 'none'

  const addEdge = (from: string, to: string, kind: FlowEdgeKind, rate: number, estimated: boolean) => {
    if (from === to || !nodes.has(from) || !nodes.has(to)) return
    const key = edgeKey(from, to, kind)
    const prev = edges.get(key)
    if (prev) { prev.rate += rate; if (estimated) prev.estimated = true; return }
    edges.set(key, { from, to, rate, kind, ...(estimated ? { estimated: true } : {}) })
  }

  // Exchanges.
  const exchangeByKey = new Map<string, FlowExchangeIn>()
  for (const e of input.exchanges) {
    exchangeByKey.set(keyOf(e.vhost, e.name), e)
    nodes.set(exchangeId(e.vhost, e.name), {
      id: exchangeId(e.vhost, e.name), kind: 'exchange', label: e.name || DEFAULT_EXCHANGE_LABEL,
      sub: subLine(e.type, e.vhost, o.vhost), rateIn: e.rateIn, rateOut: e.rateOut, tone: 'neutral', vhost: e.vhost, name: e.name
    })
  }
  const ensureExchange = (vhost: string, name: string) => {
    const id = exchangeId(vhost, name)
    if (!nodes.has(id)) nodes.set(id, { id, kind: 'exchange', label: name || DEFAULT_EXCHANGE_LABEL, sub: subLine('direct', vhost, o.vhost), rateIn: 0, rateOut: 0, tone: 'neutral', vhost, name })
    return id
  }

  // Queues (dead-letter targets are DLQs whatever their names).
  const dlqPattern = safeRegExp(o.dlqPattern)
  const queueByKey = new Map<string, FlowQueueIn>()
  for (const q of input.queues) queueByKey.set(keyOf(q.vhost, q.name), q)
  const dlqKeys = new Set<string>()
  const directDlTargets = new Set<string>() // queues the default exchange dead-letters into
  const dlxKeys = new Set<string>() // exchanges some queue dead-letters into
  for (const q of input.queues) {
    if (q.dlx === null) continue
    if (q.dlx === '' && q.dlxKey) { dlqKeys.add(keyOf(q.vhost, q.dlxKey)); directDlTargets.add(keyOf(q.vhost, q.dlxKey)) }
    if (q.dlx) {
      dlxKeys.add(keyOf(q.vhost, q.dlx))
      const x = exchangeByKey.get(keyOf(q.vhost, q.dlx))
      for (const b of input.bindings) {
        if (b.vhost === q.vhost && b.source === q.dlx && b.destinationType === 'queue' && bindingMatches(x?.type ?? 'direct', b.routingKey, q.dlxKey)) dlqKeys.add(keyOf(b.vhost, b.destination))
      }
    }
  }
  for (const q of input.queues) {
    const isDlq = dlqKeys.has(keyOf(q.vhost, q.name)) || (dlqPattern?.test(q.name) ?? false)
    nodes.set(queueId(q.vhost, q.name), {
      id: queueId(q.vhost, q.name), kind: 'queue', label: q.name, sub: o.vhost === null && q.vhost !== '/' ? q.vhost : undefined,
      depth: q.messages, rateIn: q.publishRate, rateOut: q.deliverRate, tone: queueTone(q, isDlq, o), consumers: q.consumers,
      ...(isDlq ? { dlq: true } : {}), vhost: q.vhost, name: q.name
    })
  }

  // Producers: channels that publish, grouped by app across their connections.
  const appOf = new Map(input.connections.map(c => [c.name, c.app || c.name]))
  const app = (connection: string) => appOf.get(connection) || connection || 'unknown'
  const producerConns = new Map<string, Set<string>>()
  const ensureProducer = (connection: string) => {
    const a = app(connection)
    const id = producerId(a)
    if (!nodes.has(id)) nodes.set(id, { id, kind: 'producer', label: a, rateIn: 0, rateOut: 0, tone: 'neutral', consumers: 0 })
    const set = producerConns.get(id) ?? new Set<string>()
    if (connection) set.add(connection)
    producerConns.set(id, set)
    return id
  }
  // Publish rate left to attribute, per producer and vhost.
  const unattributed = new Map<string, Map<string, number>>()
  for (const ch of input.channels) {
    if (ch.publishRate <= 0) continue
    const id = ensureProducer(ch.connection)
    nodes.get(id)!.rateOut! += ch.publishRate
    const byVhost = unattributed.get(id) ?? new Map<string, number>()
    byVhost.set(ch.vhost, (byVhost.get(ch.vhost) ?? 0) + ch.publishRate)
    unattributed.set(id, byVhost)
  }

  // Exact edges from exchange details.
  let exact = false
  const exactOut = new Set<string>() // exchange keys whose outgoing list is used
  const exactIn = new Map<string, number>() // exchange key → publish rate attributed exactly
  for (const d of input.details) {
    const xKey = keyOf(d.vhost, d.exchange)
    const xId = ensureExchange(d.vhost, d.exchange)
    if (d.incoming.length) {
      exact = true
      for (const i of d.incoming) {
        const pId = ensureProducer(i.connection)
        addEdge(pId, xId, 'publish', i.rate, false)
        exactIn.set(xKey, (exactIn.get(xKey) ?? 0) + i.rate)
        const byVhost = unattributed.get(pId)
        if (byVhost) byVhost.set(d.vhost, Math.max(0, (byVhost.get(d.vhost) ?? 0) - i.rate))
        if (!input.channels.some(c => c.name === i.channel && c.publishRate > 0)) nodes.get(pId)!.rateOut! += i.rate
      }
    }
    if (d.outgoing.length) {
      exact = true
      exactOut.add(xKey)
      for (const out of d.outgoing) {
        const qId = queueId(out.vhost, out.queue)
        if (nodes.has(qId)) addEdge(xId, qId, 'route', out.rate, false)
      }
    }
  }

  // Estimated publish edges: what is left of each producer's rate, shared by the vhost's exchanges
  // in proportion to the publish rate their details did not explain.
  for (const [pId, byVhost] of unattributed) {
    for (const [vhost, left] of byVhost) {
      if (left <= 0.0001) continue
      const open = input.exchanges.filter(e => e.vhost === vhost && e.rateIn - (exactIn.get(keyOf(e.vhost, e.name)) ?? 0) > 0.0001)
      // Dead-letter exchanges get their messages from queues, not producers, unless nothing else is busy.
      const published = open.filter(e => !dlxKeys.has(keyOf(e.vhost, e.name)))
      const targets = published.length ? published : open
      const weight = targets.reduce((s, e) => s + e.rateIn - (exactIn.get(keyOf(e.vhost, e.name)) ?? 0), 0)
      for (const e of targets) addEdge(pId, exchangeId(e.vhost, e.name), 'publish', left * (e.rateIn - (exactIn.get(keyOf(e.vhost, e.name)) ?? 0)) / weight, true)
    }
  }

  // Route edges from bindings. A queue's publish rate is shared by its active sources; a queue that
  // takes messages with no active binding got them from the default exchange (or a sender that
  // publishes straight to it). Bindings of exchanges with exact outgoing lists keep zero-rate
  // structure only.
  const incomingByQueue = new Map<string, FlowBindingIn[]>()
  for (const b of input.bindings) {
    if (b.destinationType !== 'queue' || !b.source) continue
    const list = incomingByQueue.get(keyOf(b.vhost, b.destination)) ?? []
    list.push(b)
    incomingByQueue.set(keyOf(b.vhost, b.destination), list)
  }
  const exactIntoQueue = new Map<string, number>()
  for (const e of edges.values()) if (e.kind === 'route') exactIntoQueue.set(e.to, (exactIntoQueue.get(e.to) ?? 0) + e.rate)
  for (const q of input.queues) {
    const qKey = keyOf(q.vhost, q.name)
    const qId = queueId(q.vhost, q.name)
    const sources = incomingByQueue.get(qKey) ?? []
    const left = Math.max(0, q.publishRate - (exactIntoQueue.get(qId) ?? 0))
    const active = sources.filter(b => !exactOut.has(keyOf(b.vhost, b.source)) && (exchangeByKey.get(keyOf(b.vhost, b.source))?.rateOut ?? 0) > 0)
    for (const b of sources) {
      const xId = ensureExchange(b.vhost, b.source)
      if (exactOut.has(keyOf(b.vhost, b.source))) { addEdge(xId, qId, 'route', 0, false); continue }
      const share = active.includes(b) && left > 0 ? left / active.length : 0
      addEdge(xId, qId, 'route', share, share > 0)
    }
    const defaultExact = exactOut.has(keyOf(q.vhost, ''))
    if (left > 0.0001 && active.length === 0 && !defaultExact && !directDlTargets.has(qKey) && !exactIntoQueue.has(qId)) addEdge(ensureExchange(q.vhost, ''), qId, 'route', left, true)
  }
  // Exchange-to-exchange bindings: the destination's publish rate shared by its active sources.
  const e2e = input.bindings.filter(b => b.destinationType === 'exchange' && b.source)
  for (const b of e2e) {
    const dest = exchangeByKey.get(keyOf(b.vhost, b.destination))
    const peers = e2e.filter(p => p.vhost === b.vhost && p.destination === b.destination && (exchangeByKey.get(keyOf(p.vhost, p.source))?.rateOut ?? 0) > 0)
    const active = peers.includes(b)
    const rate = active && dest ? dest.rateIn / peers.length : 0
    addEdge(ensureExchange(b.vhost, b.source), ensureExchange(b.vhost, b.destination), 'route', rate, rate > 0)
  }

  // Deliver edges: each queue's deliver rate shared by its consumers, grouped by app.
  const consumerConns = new Map<string, Set<string>>()
  const perQueue = new Map<string, Map<string, number>>()
  for (const c of input.consumers) {
    const qKey = keyOf(c.vhost, c.queue)
    if (!queueByKey.has(qKey)) continue
    const a = app(c.connection)
    const id = consumerId(a)
    if (!nodes.has(id)) nodes.set(id, { id, kind: 'consumer', label: a, rateIn: 0, rateOut: 0, tone: 'neutral', consumers: 0 })
    const set = consumerConns.get(id) ?? new Set<string>()
    if (c.connection) set.add(c.connection)
    consumerConns.set(id, set)
    const groups = perQueue.get(qKey) ?? new Map<string, number>()
    groups.set(id, (groups.get(id) ?? 0) + 1)
    perQueue.set(qKey, groups)
  }
  for (const [qKey, groups] of perQueue) {
    const q = queueByKey.get(qKey)!
    const total = [...groups.values()].reduce((s, n) => s + n, 0)
    for (const [cId, count] of groups) {
      const rate = q.deliverRate * count / total
      addEdge(queueId(q.vhost, q.name), cId, 'deliver', rate, groups.size > 1 && rate > 0)
      nodes.get(cId)!.rateOut! += rate
    }
  }

  // Dead-letter edges: queue → DLX → DLQ, or queue → DLQ straight through the default exchange.
  // Rates: the DLQ's publish rate shared by the queues that dead-letter into it.
  const dlSources = new Map<string, string[]>() // DLQ id or DLX id → source queue ids
  const pushSource = (target: string, source: string) => { const l = dlSources.get(target) ?? []; l.push(source); dlSources.set(target, l) }
  const dlxTargets = new Map<string, Set<string>>() // DLX id → DLQ ids its dead letters reach
  for (const q of input.queues) {
    if (q.dlx === null) continue
    const from = queueId(q.vhost, q.name)
    if (q.dlx === '') {
      if (!q.dlxKey || q.dlxKey === q.name) continue
      const to = queueId(q.vhost, q.dlxKey)
      if (nodes.has(to)) pushSource(to, from)
      continue
    }
    const xId = ensureExchange(q.vhost, q.dlx)
    pushSource(xId, from)
    const x = exchangeByKey.get(keyOf(q.vhost, q.dlx))
    const reach = dlxTargets.get(xId) ?? new Set<string>()
    for (const b of input.bindings) {
      if (b.vhost !== q.vhost || b.source !== q.dlx || b.destinationType !== 'queue') continue
      if (bindingMatches(x?.type ?? 'direct', b.routingKey, q.dlxKey)) reach.add(queueId(b.vhost, b.destination))
    }
    dlxTargets.set(xId, reach)
  }
  for (const [target, sources] of dlSources) {
    const t = nodes.get(target)
    const inflow = t?.rateIn ?? 0
    for (const s of sources) addEdge(s, target, 'deadletter', inflow / sources.length, inflow > 0)
  }
  for (const [xId, reach] of dlxTargets) {
    for (const qId of reach) {
      const routed = edges.get(edgeKey(xId, qId, 'route'))
      if (routed) { edges.delete(edgeKey(xId, qId, 'route')); addEdge(xId, qId, 'deadletter', routed.rate, routed.estimated === true) }
      else addEdge(xId, qId, 'deadletter', nodes.get(qId)?.rateIn ?? 0, true)
    }
  }

  for (const [id, set] of producerConns) nodes.get(id)!.consumers = set.size
  for (const [id, set] of consumerConns) nodes.get(id)!.consumers = set.size
  for (const n of nodes.values()) {
    if ((n.kind === 'producer' || n.kind === 'consumer') && (n.consumers ?? 0) > 1) n.sub = `${n.consumers} connections`
  }

  // Idle system exchanges with no edge are noise: amq.* and the default exchange.
  const touched = new Set<string>()
  for (const e of edges.values()) { touched.add(e.from); touched.add(e.to) }
  for (const n of [...nodes.values()]) {
    if (n.kind === 'exchange' && !touched.has(n.id) && !(n.rateIn ?? 0) && (n.name === '' || n.name?.startsWith('amq.'))) nodes.delete(n.id)
  }

  const allNodes = [...nodes.values()]
  const totals = {
    nodes: allNodes.length,
    publishRate: round(input.queues.reduce((s, q) => s + q.publishRate, 0)),
    deliverRate: round(input.queues.reduce((s, q) => s + q.deliverRate, 0))
  }
  const ranked = truncate(allNodes, [...edges.values()], o.maxNodes, new Set(o.previous ?? []), o.groupBy, o.expand)

  let notice: string | undefined
  if (ratesOff) notice = 'Message rates are off on this broker (management.rates_mode = none): showing bindings only.'
  else if (!exact && ranked.edges.some(e => e.estimated)) notice = 'Rates per edge are estimated from bindings; set management.rates_mode = detailed for exact per-channel edges.'
  else if ((o.detailsSkipped ?? 0) > 0) notice = `Exact rates for the ${MAX_DETAILS} busiest exchanges; ${o.detailsSkipped} more are estimated.`

  return {
    ts: o.now ?? Date.now(),
    vhost: o.vhost,
    nodes: ranked.nodes.map(roundNode),
    edges: ranked.edges.map(e => ({ ...e, rate: round(e.rate) })),
    truncated: ranked.truncated,
    ratesMode: input.ratesMode,
    exact,
    ...(notice ? { notice } : {}),
    totals,
    requests: o.requests ?? 0
  }
}

function subLine(type: string, vhost: string, scope: string | null): string {
  return scope === null && vhost !== '/' ? `${type} · ${vhost}` : type
}

function roundNode(n: FlowNode): FlowNode {
  const out: FlowNode = { ...n }
  if (out.rateIn !== undefined) out.rateIn = round(out.rateIn)
  if (out.rateOut !== undefined) out.rateOut = round(out.rateOut)
  for (const k of Object.keys(out) as (keyof FlowNode)[]) if (out[k] === undefined) delete out[k]
  return out
}

// ---------------------------------------------------------------------------
// Ranking and truncation

/** A node's weight: its rates and the rates of its edges, a little for depth, a little for any edge. */
export function nodeScores(nodes: readonly FlowNode[], edges: readonly FlowEdge[]): Map<string, number> {
  const scores = new Map<string, number>()
  for (const n of nodes) scores.set(n.id, (n.rateIn ?? 0) + (n.rateOut ?? 0) + (n.depth ? 0.001 * Math.log10(1 + n.depth) : 0))
  for (const e of edges) {
    for (const id of [e.from, e.to]) scores.set(id, (scores.get(id) ?? 0) + e.rate + 1e-6)
  }
  return scores
}

const compareIds = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0)

/**
 * Keeps at most `maxNodes` nodes: DLQs that hold messages always, then the busiest (last tick's
 * nodes count a quarter more, so the set does not flicker), at least the busiest node of each kind.
 * The rest of each kind collapses into one "+N more" node with their edges merged into it.
 * Nodes come out by kind, then id, with "+N more" last in its kind.
 */
export function truncate(
  nodes: readonly FlowNode[],
  edges: readonly FlowEdge[],
  maxNodes: number,
  previous: ReadonlySet<string> = new Set(),
  groupBy: FlowRequest['groupBy'] = 'prefix',
  expand: readonly string[] = []
): { nodes: FlowNode[]; edges: FlowEdge[]; truncated: boolean } {
  const order = (list: FlowNode[]) => list.sort((a, b) => KIND_ORDER.indexOf(a.kind) - KIND_ORDER.indexOf(b.kind) || Number(a.id.startsWith('more:')) - Number(b.id.startsWith('more:')) || compareIds(a.id, b.id))
  if (nodes.length <= maxNodes) return { nodes: order([...nodes]), edges: sortEdges([...edges]), truncated: false }

  const raw = nodeScores(nodes, edges)
  const score = (n: FlowNode) => (raw.get(n.id) ?? 0) * (previous.has(n.id) ? 1.25 : 1) + (previous.has(n.id) ? 1e-4 : 0)
  const byScore = (a: FlowNode, b: FlowNode) => score(b) - score(a) || compareIds(a.id, b.id)
  const kinds = KIND_ORDER.filter(k => nodes.some(n => n.kind === k))
  // Leave room for one "+N more" per kind that overflows; assume every kind might.
  const budget = Math.max(kinds.length, maxNodes - kinds.length)
  const kept = new Set<string>()
  const keep = (n: FlowNode) => { if (kept.size < budget) kept.add(n.id) }
  nodes.filter(n => n.dlq && (n.depth ?? 0) > 0).sort((a, b) => (b.depth ?? 0) - (a.depth ?? 0) || compareIds(a.id, b.id)).forEach(keep)
  for (const k of kinds) { const top = nodes.filter(n => n.kind === k).sort(byScore)[0]; if (top) keep(top) }
  for (const n of [...nodes].sort(byScore)) { if (kept.size >= budget) break; keep(n) }

  const mapTo = new Map<string, string>()
  const headers: FlowNode[] = []
  const grouped = new Map<string, FlowNode[]>()
  const queues = nodes.filter(n => n.kind === 'queue')
  const queueBudget = queues.filter(n => kept.has(n.id)).length
  if (groupBy === 'prefix' && queues.length > queueBudget) {
    for (const n of queues) {
      const sep = n.name?.search(/[.:]/) ?? -1
      if (sep <= 0 || n.vhost === undefined) continue
      const prefix = n.name!.slice(0, sep)
      const id = `g:${keyOf(n.vhost, prefix)}`
      const members = grouped.get(id) ?? []
      members.push(n)
      grouped.set(id, members)
    }
    for (const [id, members] of grouped) if (members.length < 2) grouped.delete(id)
  }
  if (grouped.size) {
    const loaded = (n: FlowNode) => !!n.dlq && (n.depth ?? 0) > 0
    const tones: Record<FlowTone, number> = { neutral: 0, warning: 1, danger: 2 }
    const depth = (n: FlowNode) => n.depth ?? 0
    const sum = (members: FlowNode[], field: 'depth' | 'rateIn' | 'rateOut' | 'consumers') => members.reduce((s, n) => s + (n[field] ?? 0), 0)
    for (const n of queues) kept.delete(n.id)
    for (const n of queues.filter(loaded)) kept.add(n.id)
    const groups = [...grouped].map(([id, members]) => ({ id, members, depth: sum(members, 'depth') }))
    groups.sort((a, b) => b.depth - a.depth || compareIds(a.id, b.id))
    // Reserve headers before selecting optional individual queues. Loaded DLQs
    // always retain their header, even when that forces a soft budget overflow.
    const chosen = new Set(groups.filter(g => g.members.some(loaded)).map(g => g.id))
    const used = () => chosen.size + queues.filter(n => kept.has(n.id)).length
    for (const g of groups) if (used() < queueBudget) chosen.add(g.id)
    for (const g of groups) {
      if (!chosen.has(g.id)) continue
      const { id, members } = g
      const prefix = members[0].name!.slice(0, members[0].name!.search(/[.:]/))
      const want = expand.includes(id + '*') ? members.length : expand.includes(id) ? 4 : 0
      for (const n of [...members].sort(byScore).slice(0, want)) kept.add(n.id)
      const tone = members.reduce<FlowTone>((worst, n) => tones[n.tone ?? 'neutral'] > tones[worst] ? n.tone! : worst, 'neutral')
      headers.push({
        id, kind: 'queue', label: prefix + '.*', sub: `${members.length} queues`,
        vhost: members[0].vhost, depth: g.depth, rateIn: sum(members, 'rateIn'),
        rateOut: sum(members, 'rateOut'), consumers: sum(members, 'consumers'), tone,
        dlq: members.some(loaded),
        group: { prefix, count: members.length, members: [...members].sort((a, b) => depth(b) - depth(a) || compareIds(a.name!, b.name!)).map(n => ({
          id: n.id, name: n.name!, depth: depth(n), dlq: !!n.dlq, tone: n.tone ?? 'neutral', shown: kept.has(n.id)
        })) }
      })
      for (const n of members) if (!kept.has(n.id)) mapTo.set(n.id, id)
    }
    const groupedIds = new Set(groups.flatMap(g => g.members.map(n => n.id)))
    for (const n of queues.filter(n => !groupedIds.has(n.id)).sort(byScore)) if (used() < queueBudget) kept.add(n.id)
    headers.sort((a, b) => tones[b.tone!] - tones[a.tone!] ||
      depth(b) * (previous.has(b.id) ? 1.25 : 1) - depth(a) * (previous.has(a.id) ? 1.25 : 1) || compareIds(a.id, b.id))
  }
  const out: FlowNode[] = nodes.filter(n => kept.has(n.id)).map(n => ({ ...n }))
  for (const h of headers) for (const n of out) {
    if (h.group!.members.some(m => m.id === n.id)) n.groupId = h.id
  }
  for (const k of kinds) {
    const rest = nodes.filter(n => n.kind === k && !kept.has(n.id) && !mapTo.has(n.id))
    if (!rest.length) continue
    const id = moreId(k)
    const sum = (f: (n: FlowNode) => number | undefined) => rest.reduce((s, n) => s + (f(n) ?? 0), 0)
    out.push({
      id, kind: k, label: `+${rest.length} more`, sub: plural(rest.length, k), more: rest.length, tone: 'neutral',
      rateIn: sum(n => n.rateIn), rateOut: sum(n => n.rateOut),
      ...(k === 'queue' ? { depth: sum(n => n.depth), consumers: sum(n => n.consumers) } : {})
    })
    for (const n of rest) mapTo.set(n.id, id)
  }
  const merged = new Map<string, FlowEdge>()
  for (const e of edges) {
    const from = mapTo.get(e.from) ?? e.from
    const to = mapTo.get(e.to) ?? e.to
    if (from === to) continue
    const key = edgeKey(from, to, e.kind)
    const prev = merged.get(key)
    if (prev) { prev.rate += e.rate; if (e.estimated) prev.estimated = true }
    else merged.set(key, { ...e, from, to })
  }
  const sorted = order(out)
  if (headers.length) {
    const queueRows = headers.flatMap(h => [h, ...sorted.filter(n => n.groupId === h.id)])
    const plain = sorted.filter(n => !n.groupId)
    const insert = plain.findIndex(n => KIND_ORDER.indexOf(n.kind) >= KIND_ORDER.indexOf('queue'))
    plain.splice(insert < 0 ? plain.length : insert, 0, ...queueRows)
    return { nodes: plain, edges: sortEdges([...merged.values()]), truncated: true }
  }
  return { nodes: sorted, edges: sortEdges([...merged.values()]), truncated: true }
}

function sortEdges(edges: FlowEdge[]): FlowEdge[] {
  return edges.sort((a, b) => compareIds(edgeKey(a.from, a.to, a.kind), edgeKey(b.from, b.to, b.kind)))
}

function plural(n: number, kind: FlowNodeKind): string {
  const word = kind === 'producer' ? 'producer' : kind === 'exchange' ? 'exchange' : kind === 'queue' ? 'queue' : 'consumer'
  return `${n} ${word}${n === 1 ? '' : 's'}`
}

/** What "Tap messages" opens for a node or an edge; null when there is nothing to tap. */
export function tapTargetOf(graph: Pick<FlowGraph, 'nodes'>, ref: { node: string } | { edge: FlowEdge }):
  { vhost: string; exchange?: string; queue?: string } | null {
  const byId = (id: string) => graph.nodes.find(n => n.id === id)
  if ('node' in ref) {
    const n = byId(ref.node)
    if (!n || n.more || n.vhost === undefined || n.name === undefined) return null
    if (n.kind === 'exchange') return { vhost: n.vhost, exchange: n.name }
    if (n.kind === 'queue') return { vhost: n.vhost, queue: n.name }
    return null
  }
  const from = byId(ref.edge.from), to = byId(ref.edge.to)
  if (!from || !to || from.more || to.more || from.group || to.group) return null
  if (ref.edge.kind === 'deadletter' && to.kind === 'queue' && to.vhost !== undefined) return { vhost: to.vhost, queue: to.name }
  if (from.kind === 'exchange' && to.kind === 'queue' && from.vhost !== undefined) return { vhost: from.vhost, exchange: from.name, queue: to.name }
  if (from.kind === 'exchange' && to.kind === 'exchange' && from.vhost !== undefined) return { vhost: from.vhost, exchange: from.name }
  if (to.kind === 'exchange' && to.vhost !== undefined) return { vhost: to.vhost, exchange: to.name }
  if (from.kind === 'queue' && from.vhost !== undefined) return { vhost: from.vhost, queue: from.name }
  if (to.kind === 'queue' && to.vhost !== undefined) return { vhost: to.vhost, queue: to.name }
  return null
}
