// Fictional e-commerce broker for the live flow demo, the showcase screenshot and tests. Nothing
// here comes from a real broker. Rates breathe over time so the demo animates like a live one.
import { buildFlow, normalizeFlowInput, type FlowGraph, type FlowInput, type FlowRequest } from '../flow-model'
import type { TapMessage, TapPollResult, TapStartResult, TapTarget } from '../protocol-tap'

const wave = (t: number, seed: number) => 0.5 + 0.35 * Math.sin(t / 9 + seed) + 0.15 * Math.sin(t / 2.7 + seed * 3)
const dl = (exchange: string, key?: string) => ({ 'x-dead-letter-exchange': exchange, ...(key ? { 'x-dead-letter-routing-key': key } : {}) })

type Q = [name: string, depth: number, consumers: number, pub: number, del: number, args?: Record<string, string>]
const QUEUES: Q[] = [
  ['orders.created', 812, 6, 14, 15, dl('orders.dlx', 'orders.created')],
  ['orders.created.dlq', 24, 0, 0.3, 0],
  ['orders.cancelled', 3, 2, 1.2, 1.2],
  ['payments.capture', 41, 4, 6, 6.4, dl('payments.dlx', 'capture')],
  ['payments.capture.dlq', 0, 0, 0, 0],
  ['payments.refund', 0, 2, 0.4, 0.4],
  ['inventory.reserve', 156, 3, 8, 9, dl('', 'inventory.reserve.dlq')],
  ['inventory.reserve.dlq', 0, 0, 0, 0],
  ['email.send', 97, 2, 4.5, 5.2, dl('notifications.dlx', 'email.send')],
  ['email.send.dlq', 0, 0, 0, 0],
  ['sms.send', 6, 1, 1.1, 1.1],
  ['search.index', 63, 1, 2.5, 3],
  ['analytics.events', 1400, 1, 22, 19],
  ['shipping.label', 18, 2, 2, 1.8],
  ['cart.abandoned', 0, 0, 0, 0]
]
const EXCHANGES: [string, string][] = [
  ['', 'direct'], ['amq.topic', 'topic'], ['orders', 'topic'], ['payments', 'direct'], ['inventory', 'topic'],
  ['notifications', 'fanout'], ['events', 'topic'], ['orders.dlx', 'direct'], ['payments.dlx', 'direct'], ['notifications.dlx', 'direct']
]
const BINDINGS: [string, string, string][] = [
  ['orders', 'orders.created', 'order.created'], ['orders', 'orders.cancelled', 'order.cancelled'],
  ['orders', 'inventory.reserve', 'order.created'], ['orders', 'shipping.label', 'order.paid'],
  ['payments', 'payments.capture', 'capture'], ['payments', 'payments.refund', 'refund'],
  ['inventory', 'search.index', 'stock.#'], ['notifications', 'email.send', ''], ['notifications', 'sms.send', ''],
  ['events', 'analytics.events', '#'], ['orders.dlx', 'orders.created.dlq', 'orders.created'],
  ['payments.dlx', 'payments.capture.dlq', 'capture'], ['notifications.dlx', 'email.send.dlq', 'email.send']
]
type P = [app: string, connections: number, perExchange: Record<string, number>]
const PRODUCERS: P[] = [
  ['checkout-api', 3, { orders: 0.62, payments: 0.38 }],
  ['payment-gateway', 1, { payments: 0.6, notifications: 0.4 }],
  ['inventory-service', 2, { inventory: 1 }],
  ['storefront-web', 4, { events: 0.85, notifications: 0.15 }],
  ['order-service', 2, { orders: 0.8, notifications: 0.2 }]
]
const CONSUMERS: [app: string, queues: string[]][] = [
  ['fulfillment-worker', ['orders.created', 'shipping.label']],
  ['billing-worker', ['payments.capture', 'payments.refund', 'orders.cancelled']],
  ['stock-keeper', ['inventory.reserve']],
  ['mailer', ['email.send', 'sms.send']],
  ['search-indexer', ['search.index']],
  ['analytics-sink', ['analytics.events']]
]

/** Raw Management API answers for the fictional broker at time `t` (seconds). */
export function demoRaw(t: number) {
  const k = (seed: number) => 0.55 + wave(t, seed) * 0.9
  const queues = QUEUES.map(([name, depth, consumers, pub, del, args], i) => {
    const f = k(i)
    const grow = name === 'orders.created.dlq' ? Math.floor(t / 6) : Math.round(depth * 0.12 * Math.sin(t / 11 + i))
    return {
      name, vhost: '/', messages: Math.max(0, depth + grow), messages_ready: Math.max(0, depth + grow), messages_unacknowledged: Math.round(consumers * 2),
      consumers, arguments: args ?? {},
      message_stats: { publish_details: { rate: pub * f }, deliver_get_details: { rate: del * f } }
    }
  })
  const queueRate = (name: string) => queues.find(q => q.name === name)!.message_stats.publish_details.rate
  const routedFrom = (x: string) => BINDINGS.filter(b => b[0] === x).reduce((s, b) => s + queueRate(b[1]), 0)
  const exchanges = EXCHANGES.map(([name, type]) => {
    const out = name ? routedFrom(name) : queueRate('inventory.reserve.dlq')
    return { name, vhost: '/', type, internal: false, message_stats: { publish_in_details: { rate: name.endsWith('.dlx') ? out : out * 0.82 }, publish_out_details: { rate: out } } }
  })
  const bindings = BINDINGS.map(([source, destination, routing_key]) => ({ source, vhost: '/', destination, destination_type: 'queue', routing_key }))
  const connections: { name: string; user: string; peer_host: string; client_properties: { connection_name: string } }[] = []
  const channels: { name: string; vhost: string; connection_details: { name: string }; message_stats: { publish_details: { rate: number } } }[] = []
  const details: { name: string; vhost: string; incoming: unknown[]; outgoing: unknown[] }[] = []
  PRODUCERS.forEach(([app, count, share], pi) => {
    for (let c = 0; c < count; c++) {
      const conn = `10.0.${pi + 2}.${10 + c}:5${4100 + c} -> 10.0.1.5:5672`
      connections.push({ name: conn, user: 'shop', peer_host: `10.0.${pi + 2}.${10 + c}`, client_properties: { connection_name: app } })
      let total = 0
      for (const [x, s] of Object.entries(share)) {
        const xIn = exchanges.find(e => e.name === x)!.message_stats.publish_in_details.rate
        const sharers = PRODUCERS.filter(p => p[2][x]).reduce((sum, p) => sum + p[1] * p[2][x], 0)
        const rate = xIn * s / sharers
        total += rate
        let d = details.find(e => e.name === x)
        if (!d) { d = { name: x, vhost: '/', incoming: [], outgoing: [] }; details.push(d) }
        d.incoming.push({ channel_details: { name: `${conn} (1)`, connection_name: conn }, stats: { publish_details: { rate } } })
      }
      channels.push({ name: `${conn} (1)`, vhost: '/', connection_details: { name: conn }, message_stats: { publish_details: { rate: total } } })
    }
  })
  // Exact outgoing lists for the two busiest exchanges; the rest stay estimated, as on a real broker past the cap.
  for (const d of details.filter(d => d.name === 'orders' || d.name === 'events')) {
    d.outgoing = BINDINGS.filter(b => b[0] === d.name).map(b => ({ queue: { name: b[1], vhost: '/' }, stats: { publish_details: { rate: queueRate(b[1]) } } }))
  }
  const consumers: unknown[] = []
  CONSUMERS.forEach(([app, qs], ci) => {
    for (let i = 0; i < 2; i++) {
      const conn = `10.0.${20 + ci}.${30 + i}:5${5200 + i} -> 10.0.1.5:5672`
      connections.push({ name: conn, user: 'shop', peer_host: `10.0.${20 + ci}.${30 + i}`, client_properties: { connection_name: app } })
      for (const q of qs) consumers.push({ queue: { name: q, vhost: '/' }, channel_details: { name: `${conn} (1)`, connection_name: conn } })
    }
  })
  return { queues, exchanges, bindings, channels, connections, consumers, details, ratesMode: 'detailed' }
}

export function demoInput(t: number): FlowInput {
  return normalizeFlowInput(demoRaw(t))
}

/** One demo tick, built by the same model as the worker's. */
export function demoGraph(t: number, request: FlowRequest = {}, previous?: string[]): FlowGraph {
  return buildFlow(demoInput(t), {
    vhost: request.vhost || '/', maxNodes: request.maxNodes, groupBy: request.groupBy, expand: request.expand, metric: 'messages', warnAt: 1000, dangerAt: 10000,
    dlqPattern: '(\\.dlq|\\.dead|[-_.]dlx|[-_]dlq)$', previous, now: 1_700_000_000_000 + t * 1000, requests: 8
  })
}

const ITEMS = ['sku-1042 Trail runner', 'sku-2210 Rain shell', 'sku-0937 Wool socks', 'sku-5521 Headlamp', 'sku-3304 Water bottle']

/** A demo tap: fictional order, payment and email messages. */
export function demoTap() {
  let seq = 0
  let started = 0
  let target: TapTarget | null = null
  const make = (now: number): TapMessage => {
    seq++
    const key = target?.queue?.startsWith('payments') ? 'capture' : target?.queue?.startsWith('email') ? 'email.send' : 'order.created'
    const body = key === 'capture'
      ? { paymentId: `pay_${7000 + seq}`, orderId: `ord_${41000 + seq}`, amount: { value: 1900 + seq * 37 % 9000, currency: 'EUR' }, method: 'card' }
      : key === 'email.send'
        ? { template: 'order-confirmation', to: `customer${seq}@example.com`, orderId: `ord_${41000 + seq}` }
        : { orderId: `ord_${41000 + seq}`, customerId: `cus_${900 + (seq * 7) % 300}`, items: [{ sku: ITEMS[seq % ITEMS.length], qty: 1 + (seq % 3) }], total: 2499 + (seq * 131) % 8000 }
    const payload = JSON.stringify(body)
    return {
      seq, ts: now, exchange: target?.exchange ?? (key === 'capture' ? 'payments' : 'orders'), routingKey: key, redelivered: seq % 17 === 0,
      properties: { content_type: 'application/json', delivery_mode: 2, message_id: `msg-${seq}`, headers: { 'x-trace-id': `trace-${1000 + seq}` } },
      payload, payloadEncoding: 'string', bytes: payload.length, truncated: false
    }
  }
  return {
    async tapStart(t: TapTarget): Promise<TapStartResult> {
      if (t.exchange === '' && !t.queue) throw Object.assign(new Error('The default exchange routes by queue name.'), { code: 'unsupported' })
      target = t; started = Date.now(); seq = 0
      return { tapId: 'tap-demo', queue: 'orca.tap.demo', bindings: t.queue && t.exchange ? 1 : 2 }
    },
    async tapPoll(): Promise<TapPollResult> {
      const now = Date.now()
      const n = target ? 1 + Math.floor(Math.random() * 3) : 0
      return { messages: Array.from({ length: n }, (_, i) => make(now - (n - i) * 90)), dropped: 0, active: now - started < 10 * 60_000 }
    },
    async tapStop() { target = null; return { ok: true as const } }
  }
}
