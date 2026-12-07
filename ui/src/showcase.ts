// Showcase scenarios for the store screenshots (orca plugin shot . --scenario showcase-…).
// Everything here is fictional: an e-commerce demo broker. The worker polls scripts/demo-broker.mjs
// (start it first, see scripts/shoot-showcase.sh); detail, topology, list and admin answers are stubbed
// below. Without the demo broker the overview shows "Connection failed", which check accepts.
import type { CheckScenario } from 'orca/testing'
import { encodeStore, type HistoryStore } from './history'
import type { TrendPoint } from './model'
import { queueDetail, exchangeRow, connectionRow, type ListKind } from './console-model'
import { normalizeTopology } from './topology-model'
import { queueKey, saveTemplate, recordPublish, GLOBAL_SCOPE, type PublishFields, type TemplateStore, type HistoryStore as PublishHistory } from './message-tools'
import type { PeekMessage } from './actions'
import type { CheckSeed } from './ui/actions'
import type { AdminSection, AdminResult } from './protocol-admin'

export const DEMO_BROKER_URL = 'http://127.0.0.1:47672'
const now = Date.now()
const MIN = 60_000

// ---------------------------------------------------------------------------
// Trend history: 24 h of totals and the two watched queues, ending at the demo broker's numbers.

/** Smooth deterministic wiggle in about [-1, 1]. */
const wave = (t: number, seed: number) => Math.sin(t / 7 + seed) * 0.6 + Math.sin(t / 2.3 + seed * 3) * 0.3 + Math.sin(t * 1.7 + seed * 5) * 0.1

function series(count: number, stepMs: number, shape: (i: number, f: number) => Omit<TrendPoint, 'at'>, endAt: number): TrendPoint[] {
  return Array.from({ length: count }, (_, i) => ({ at: endAt - (count - 1 - i) * stepMs, ...shape(i, i / (count - 1)) }))
}
/** The last hour: a backlog builds behind a slow consumer while rates breathe around 38/41 per second. */
function lastHour(i: number, f: number): Omit<TrendPoint, 'at'> {
  const messages = Math.round(760 + 464 * Math.pow(f, 1.6) + 70 * wave(i / 12, 1) * (1 - f * 0.8))
  const unacked = Math.round(70 + 16 * f + 10 * wave(i / 12, 2))
  return { messages, ready: messages - unacked, unacked, publishRate: Math.max(5, 38 + 9 * wave(i / 12, 3)), deliverRate: Math.max(5, 41 + 7 * wave(i / 12, 4)), consumers: 20 }
}
function earlier(i: number): Omit<TrendPoint, 'at'> {
  const messages = Math.round(620 + 260 * Math.sin(i / 1380 * Math.PI * 2 - 1) + 60 * wave(i / 9, 5))
  return { messages, ready: messages - 64, unacked: 64, publishRate: 34 + 8 * wave(i / 9, 6), deliverRate: 36 + 7 * wave(i / 9, 7), consumers: 20 }
}
function queueShape(final: number, start: number, seed: number) {
  return (i: number, f: number): Omit<TrendPoint, 'at'> => {
    const messages = Math.max(0, Math.round(start + (final - start) * Math.pow(f, 1.4) + final * 0.08 * wave(i / 3, seed) * (1 - f)))
    return { messages, ready: messages, unacked: 0, publishRate: 0, deliverRate: 0, consumers: 0 }
  }
}
const lastPoll = now - 5_000
const history: HistoryStore = {
  total: [...series(1380, MIN, earlier, lastPoll - 3_600_000), ...series(719, 5_000, lastHour, lastPoll)],
  queues: {
    '/|orders.created': series(120, 30_000, queueShape(812, 520, 1), lastPoll),
    '/|payments.capture': series(120, 30_000, queueShape(41, 64, 2), lastPoll)
  }
}

// ---------------------------------------------------------------------------
// Queue details, messages and publish drafts

const consumer = (tag: string, ch: number, prefetch: number) => ({ consumer_tag: tag, channel_details: { name: `10.0.4.${20 + ch}:51${300 + ch} -> 10.0.1.5:5672 (1)` }, ack_required: true, prefetch_count: prefetch })
const binding = (source: string, destination: string, routing_key: string) => ({ source, destination, routing_key, destination_type: 'queue', arguments: {} })
const details = {
  'orders.created': queueDetail({
    name: 'orders.created', vhost: '/', type: 'quorum', state: 'running', node: 'rabbit@demo-shop-1', durable: true,
    messages: 812, messages_ready: 760, messages_unacknowledged: 52, consumers: 6, memory: 2_940_000,
    arguments: { 'x-queue-type': 'quorum', 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'orders.created.dlq' },
    message_stats: { publish_details: { rate: 14 }, deliver_get_details: { rate: 15 }, ack_details: { rate: 14.8 }, redeliver_details: { rate: 0.2 } },
    consumer_details: [consumer('order-service-1', 1, 50), consumer('order-service-2', 2, 50), consumer('order-service-3', 3, 50), consumer('fraud-check-1', 4, 10), consumer('fraud-check-2', 5, 10), consumer('analytics-tap', 6, 200)]
  }, [binding('', 'orders.created', 'orders.created'), binding('shop.events', 'orders.created', 'order.created')]),
  'orders.created.dlq': queueDetail({
    name: 'orders.created.dlq', vhost: '/', type: 'classic', state: 'running', node: 'rabbit@demo-shop-1', durable: true,
    messages: 24, messages_ready: 24, consumers: 0, memory: 118_000, idle_since: '2026-12-04 08:52:31', arguments: {}
  }, [binding('', 'orders.created.dlq', 'orders.created.dlq')])
}

const order = (id: string, sku: string, qty: number, price: number, tier: string) => JSON.stringify({
  orderId: id, customer: { id: 'cus_1042', tier }, items: [{ sku, qty, price }, { sku: 'SKU-TEE-BLK-M', qty: 1, price: 24 }],
  total: Math.round((qty * price + 24) * 100) / 100, currency: 'USD', placedAt: '2026-12-04T08:41:12Z'
})
const message = (payload: string, extra: Partial<PeekMessage> = {}): PeekMessage => ({
  payload, encoding: 'string', bytes: new TextEncoder().encode(payload).length, redelivered: false, exchange: 'shop.events',
  routingKey: 'order.created', properties: { content_type: 'application/json', delivery_mode: 2, headers: { 'x-trace-id': '4bf92f35a1c0' } }, remaining: 811, ...extra
})
const deadLetter = (id: string, reason: string) => message(JSON.stringify({ orderId: id, error: reason, attempts: 3 }), {
  exchange: '', routingKey: 'orders.created.dlq', redelivered: true, remaining: 23,
  properties: { content_type: 'application/json', headers: { 'x-first-death-reason': 'rejected', 'x-death': [{ count: 3, reason: 'rejected', queue: 'orders.created', exchange: '' }] } }
})
const target = (vhost: string, name: string) => JSON.stringify(['q', vhost, name])

const publishFields: PublishFields = {
  persistent: true, encoding: 'string', routingKey: '',
  headers: 'x-trace-id=9c1e77d0b2aa\nsource=checkout-web',
  properties: 'content_type=application/json\nmessage_id=ord_7f3k30',
  payload: JSON.stringify({ orderId: 'ord_7f3k30', customer: { id: 'cus_2210', tier: 'gold' }, items: [{ sku: 'SKU-MUG-01', qty: 2, price: 14.9 }], total: 29.8, currency: 'USD' }, null, 2)
}
const seed: CheckSeed = {
  publishDrafts: { [target('/', 'orders.created')]: { ...publishFields, repeat: '1' } },
  peekResults: {
    [target('/', 'orders.created')]: { remaining: 810, messages: [message(order('ord_7f3k29', 'SKU-MUG-01', 2, 14.9, 'gold')), message(order('ord_7f3k2a', 'SKU-CAP-RED', 1, 19.5, 'silver'), { remaining: 810 })] },
    [target('/', 'orders.created.dlq')]: { remaining: 22, messages: [deadLetter('ord_7e91c4', 'payment_declined: card expired'), deadLetter('ord_7e93aa', 'inventory: SKU-LAMP-02 out of stock')] }
  }
}
const ordersKey = queueKey('/', 'orders.created')
const templates: TemplateStore = saveTemplate(saveTemplate({}, GLOBAL_SCOPE, 'Smoke test ping', { ...publishFields, payload: '{"ping":true}' }, now - 86_400_000), ordersKey, 'New order (gold tier)', publishFields, now - 3_600_000)
const publishHistory: PublishHistory = recordPublish(recordPublish({}, ordersKey, publishFields, 1, now - 40 * MIN), ordersKey, publishFields, 5, now - 6 * MIN)

// ---------------------------------------------------------------------------
// Topology, lists and admin

const qb = (destination: string, source: string, routing_key: string) => ({ source, vhost: '/', destination, destination_type: 'queue', routing_key })
const topoQueue = (name: string, messages: number, consumers: number, dlx?: string, dlxKey?: string) => ({ name, vhost: '/', messages, consumers, arguments: dlx === undefined ? {} : { 'x-dead-letter-exchange': dlx, 'x-dead-letter-routing-key': dlxKey } })
const topology = normalizeTopology({
  exchanges: [
    { name: '', vhost: '/', type: 'direct' }, { name: 'shop.events', vhost: '/', type: 'topic' }, { name: 'payments', vhost: '/', type: 'direct' },
    { name: 'notifications', vhost: '/', type: 'fanout' }, { name: 'payments.dlx', vhost: '/', type: 'direct' }, { name: 'notifications.dlx', vhost: '/', type: 'direct' }
  ],
  bindings: [
    ...['orders.created', 'orders.created.dlq', 'inventory.reserve', 'inventory.reserve.dlq', 'email.send', 'search.index', 'payments.capture', 'shipping.label'].map(n => qb(n, '', n)),
    qb('orders.created', 'shop.events', 'order.created'),
    qb('inventory.reserve', 'shop.events', 'order.*'),
    qb('shipping.label', 'shop.events', 'order.paid'),
    qb('search.index', 'shop.events', 'product.#'),
    { source: 'shop.events', vhost: '/', destination: 'notifications', destination_type: 'exchange', routing_key: 'order.#' },
    qb('payments.capture', 'payments', 'capture'),
    qb('email.send', 'notifications', ''),
    qb('payments.capture.dlq', 'payments.dlx', 'capture'),
    qb('email.send.dlq', 'notifications.dlx', 'email.send.dlq')
  ],
  queues: [
    topoQueue('orders.created', 812, 6, '', 'orders.created.dlq'), topoQueue('orders.created.dlq', 24, 0),
    topoQueue('inventory.reserve', 156, 3, '', 'inventory.reserve.dlq'), topoQueue('inventory.reserve.dlq', 0, 0),
    topoQueue('email.send', 97, 2, 'notifications.dlx', 'email.send.dlq'), topoQueue('email.send.dlq', 0, 0),
    topoQueue('search.index', 63, 1), topoQueue('payments.capture', 41, 4, 'payments.dlx', 'capture'),
    topoQueue('payments.capture.dlq', 0, 0), topoQueue('shipping.label', 18, 2)
  ]
}, '/', now)

const ex = (name: string, type: string, pin: number, pout: number) => exchangeRow({ name, vhost: '/', type, durable: true, message_stats: { publish_in_details: { rate: pin }, publish_out_details: { rate: pout } } })
const conn = (client: string, user: string, host: number, channels: number, recv: number, send: number, minutes: number) => connectionRow({
  name: `10.0.4.${host}:51${200 + host} -> 10.0.1.5:5672`, user, vhost: '/', peer_host: `10.0.4.${host}`, peer_port: 51200 + host, client_properties: { connection_name: client },
  state: 'running', channels, protocol: 'AMQP 0-9-1', recv_oct_details: { rate: recv }, send_oct_details: { rate: send }, connected_at: now - minutes * MIN
})
const lists = {
  exchanges: { kind: 'exchanges' as const, rows: [ex('', 'direct', 6.2, 6.2), ex('amq.topic', 'topic', 0, 0), ex('notifications', 'fanout', 4.5, 4.5), ex('notifications.dlx', 'direct', 0, 0), ex('payments', 'direct', 6, 6), ex('payments.dlx', 'direct', 0, 0), ex('shop.events', 'topic', 27.4, 31.9)] },
  connections: { kind: 'connections' as const, rows: [conn('order-service', 'orders', 21, 4, 18_400, 9_200, 412), conn('payment-worker', 'payments', 22, 2, 6_100, 3_900, 388), conn('inventory-service', 'inventory', 23, 3, 7_800, 4_400, 301), conn('notifier', 'notify', 24, 2, 2_900, 5_600, 97), conn('search-indexer', 'search', 25, 1, 1_700, 3_100, 52), conn('checkout-web', 'checkout', 26, 6, 22_300, 4_800, 1_440)] }
}
const admin: Partial<Record<AdminSection, AdminResult>> = {
  vhosts: { section: 'vhosts', rows: [{ name: '/', messages: 1211, ready: 1125, unacked: 86, tracing: false, defaultQueueType: 'quorum' }, { name: 'staging', messages: 13, ready: 13, unacked: 0, tracing: false, defaultQueueType: 'classic' }] },
  policies: { section: 'policies', rows: [
    { name: 'dlx-orders', vhost: '/', pattern: '^orders\\.', applyTo: 'queues', priority: 10, definition: '{"dead-letter-exchange":""}' },
    { name: 'quorum-default', vhost: '/', pattern: '.*', applyTo: 'queues', priority: 0, definition: '{"queue-type":"quorum"}' },
    { name: 'ttl-email', vhost: '/', pattern: '^email\\.', applyTo: 'queues', priority: 5, definition: '{"message-ttl":30000}' }
  ] }
}

// ---------------------------------------------------------------------------
// Scenarios

const base: CheckScenario = {
  settings: { url: DEMO_BROKER_URL, username: 'demo', warnAt: 5000, dangerAt: 20000, autoDetectEnv: false, pollSeconds: 300, notifyLevel: false, notifyDlq: false, notifyWatch: false },
  storage: {
    // The active profile is the saved "local" one, so its watchlist and history keys carry its id.
    'watchlist:local': [{ vhost: '/', name: 'orders.created', warnAt: 2000, dangerAt: 5000 }, { vhost: '/', name: 'payments.capture', warnAt: 500 }],
    'history:local': JSON.parse(JSON.stringify(encodeStore(history))),
    profiles: [
      { id: 'local', name: 'Local Docker', url: DEMO_BROKER_URL, username: 'demo', vhost: '', readOnly: false, tone: 'success' },
      { id: 'staging', name: 'Staging', url: 'https://rabbit.staging.example.com', username: 'ops', vhost: 'staging', readOnly: false, tone: 'accent' },
      { id: 'production', name: 'Production', url: 'https://rabbit.prod.example.com', username: 'viewer', vhost: '', readOnly: true, tone: 'danger' }
    ],
    activeProfile: 'local'
  },
  requests: {
    'rmq.queue': (input: { vhost: string; name: string }) => details[input.name as keyof typeof details] ?? details['orders.created'],
    'rmq.topology': () => topology,
    'rmq.list': (input: { kind: ListKind }) => lists[input.kind as keyof typeof lists] ?? lists.exchanges,
    'rmq.mcpStatus': () => ({ running: true, address: 'http://127.0.0.1:15690/mcp', clients: 2, allowWrites: false }),
    'rmq.admin': (input: { section: AdminSection }) => admin[input.section] ?? { section: input.section, rows: [] }
  } as CheckScenario['requests']
}
const scenario = (atoms: Record<string, unknown>): CheckScenario => ({ ...base, persisted: { plugin: { refreshInterval: '5', trendRange: '1h', ...atoms } } })

export const showcase = {
  'showcase-overview': scenario({ activeTab: 'overview' }),
  'showcase-queues': scenario({ activeTab: 'queues', sort: { column: 'ready', direction: 'desc' } }),
  'showcase-queue-detail': scenario({ activeTab: 'queues', selectedQueue: { vhost: '/', name: 'orders.created' }, checkSeed: seed, publishTemplates: templates, publishHistory }),
  'showcase-dlq': scenario({ activeTab: 'queues', selectedQueue: { vhost: '/', name: 'orders.created.dlq' }, checkSeed: seed }),
  'showcase-topology': scenario({ activeTab: 'topology', topologyView: 'routing', topologyFilter: '', checkSeed: { expandTopology: true } }),
  'showcase-topology-dlx': scenario({ activeTab: 'topology', topologyView: 'dlx', topologyFilter: '', checkSeed: { expandTopology: true } }),
  'showcase-exchanges': scenario({ activeTab: 'exchanges' }),
  'showcase-connections': scenario({ activeTab: 'connections' }),
  'showcase-admin': scenario({ activeTab: 'admin', adminSection: 'policies' })
} satisfies Record<string, CheckScenario>
