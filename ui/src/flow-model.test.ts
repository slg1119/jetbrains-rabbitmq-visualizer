import { assert, test } from 'orca/testing'
import { buildFlow, busyExchanges, clampMaxNodes, normalizeFlowInput, tapTargetOf, topicMatches, truncate, type FlowEdge, type FlowInput, type FlowNode } from './flow-model'
import { demoGraph, demoInput } from './flow/fixtures'

const rate = (r: number) => ({ rate: r })
const base = (over: Partial<Record<string, unknown>> = {}) => ({
  queues: [
    { name: 'orders.created', vhost: '/', messages: 40, messages_ready: 30, messages_unacknowledged: 10, consumers: 2, arguments: { 'x-dead-letter-exchange': 'orders.dlx', 'x-dead-letter-routing-key': 'orders.created' }, message_stats: { publish_details: rate(10), deliver_get_details: rate(9) } },
    { name: 'orders.created.dlq', vhost: '/', messages: 3, consumers: 0, arguments: {}, message_stats: { publish_details: rate(0.5) } },
    { name: 'payments.capture', vhost: '/', messages: 0, consumers: 1, arguments: {}, message_stats: { publish_details: rate(4), deliver_get_details: rate(4) } }
  ],
  exchanges: [
    { name: '', vhost: '/', type: 'direct', message_stats: { publish_in_details: rate(0) } },
    { name: 'amq.topic', vhost: '/', type: 'topic' },
    { name: 'orders', vhost: '/', type: 'topic', message_stats: { publish_in_details: rate(10), publish_out_details: rate(10) } },
    { name: 'payments', vhost: '/', type: 'direct', message_stats: { publish_in_details: rate(4), publish_out_details: rate(4) } },
    { name: 'orders.dlx', vhost: '/', type: 'direct', message_stats: { publish_in_details: rate(0.5), publish_out_details: rate(0.5) } }
  ],
  bindings: [
    { source: '', vhost: '/', destination: 'orders.created', destination_type: 'queue', routing_key: 'orders.created' },
    { source: 'orders', vhost: '/', destination: 'orders.created', destination_type: 'queue', routing_key: 'order.*' },
    { source: 'payments', vhost: '/', destination: 'payments.capture', destination_type: 'queue', routing_key: 'capture' },
    { source: 'orders.dlx', vhost: '/', destination: 'orders.created.dlq', destination_type: 'queue', routing_key: 'orders.created' }
  ],
  channels: [
    { name: 'c1 (1)', vhost: '/', connection_details: { name: 'c1' }, message_stats: { publish_details: rate(10) } },
    { name: 'c2 (1)', vhost: '/', connection_details: { name: 'c2' }, message_stats: { publish_details: rate(4) } },
    { name: 'c3 (1)', vhost: '/', connection_details: { name: 'c3' } }
  ],
  connections: [
    { name: 'c1', user: 'shop', peer_host: '10.0.0.1', client_properties: { connection_name: 'checkout-api' } },
    { name: 'c2', user: 'shop', peer_host: '10.0.0.2', client_properties: { connection_name: 'payment-gateway' } },
    { name: 'c3', user: 'shop', peer_host: '10.0.0.3', client_properties: { connection_name: 'fulfillment-worker' } },
    { name: 'c4', user: 'shop', peer_host: '10.0.0.4' }
  ],
  consumers: [
    { queue: { name: 'orders.created', vhost: '/' }, channel_details: { name: 'c3 (1)', connection_name: 'c3' } },
    { queue: { name: 'orders.created', vhost: '/' }, channel_details: { name: 'c4 (1)', connection_name: 'c4' } },
    { queue: { name: 'payments.capture', vhost: '/' }, channel_details: { name: 'c3 (2)', connection_name: 'c3' } }
  ],
  details: [],
  ratesMode: 'basic',
  ...over
})
const opts = { vhost: '/', warnAt: 1000, dangerAt: 10000, metric: 'messages' as const, now: 1 }
const edge = (g: { edges: FlowEdge[] }, from: string, to: string, kind?: string) => g.edges.find(e => e.from === from && e.to === to && (!kind || e.kind === kind))
const node = (g: { nodes: FlowNode[] }, id: string) => g.nodes.find(n => n.id === id)

test('normalizes management answers and never throws on junk', () => {
  const input = normalizeFlowInput(base())
  assert.equal(input.queues.length, 3)
  assert.deepEqual(input.queues[0], { vhost: '/', name: 'orders.created', messages: 40, ready: 30, unacked: 10, consumers: 2, publishRate: 10, deliverRate: 9, dlx: 'orders.dlx', dlxKey: 'orders.created' })
  assert.equal(input.connections.find(c => c.name === 'c4')?.app, 'shop@10.0.0.4')
  assert.equal(input.ratesMode, 'basic')
  const junk = normalizeFlowInput({ queues: [null, 3, { name: 5 }], exchanges: 'x', details: [{ incoming: [{}], outgoing: [{ queue: {} }] }], ratesMode: 'weird' })
  assert.deepEqual(junk.queues, [])
  assert.equal(junk.ratesMode, 'unknown')
  assert.deepEqual(junk.details[0].incoming, [])
  assert.deepEqual(junk.details[0].outgoing, [])
})

test('basic rates mode: estimated publish/route edges, exact consumer split, DLX chain dashed', () => {
  const g = buildFlow(normalizeFlowInput(base()), { ...opts, groupBy: 'none' })
  assert.equal(g.exact, false)
  assert.match(g.notice ?? '', /estimated/)
  // checkout-api publishes 10/s, shared by the busy exchanges by their publish rates.
  const p1 = edge(g, 'p:checkout-api', 'x:/|orders', 'publish')!
  const p2 = edge(g, 'p:checkout-api', 'x:/|payments', 'publish')!
  assert.ok(Math.abs(p1.rate - 10 * 10 / 14) < 0.02, String(p1.rate))
  assert.ok(Math.abs(p2.rate - 10 * 4 / 14) < 0.02)
  assert.equal(p1.estimated, true)
  // The DLX is not a producer target.
  assert.equal(edge(g, 'p:checkout-api', 'x:/|orders.dlx'), undefined)
  // Route: queue publish rate on its active binding; the default-exchange binding is dropped.
  assert.equal(edge(g, 'x:/|orders', 'q:/|orders.created', 'route')?.rate, 10)
  assert.equal(edge(g, 'x:/|', 'q:/|orders.created'), undefined)
  // Deliver: 9/s shared by two consumer apps, one consumer each.
  assert.equal(edge(g, 'q:/|orders.created', 'c:fulfillment-worker', 'deliver')?.rate, 4.5)
  assert.equal(edge(g, 'q:/|orders.created', 'c:shop@10.0.0.4', 'deliver')?.rate, 4.5)
  assert.equal(edge(g, 'q:/|payments.capture', 'c:fulfillment-worker', 'deliver')?.rate, 4)
  assert.equal(node(g, 'c:fulfillment-worker')?.rateOut, 8.5)
  // Dead letters: queue → DLX → DLQ, the DLX → DLQ binding becomes a dead-letter edge.
  assert.equal(edge(g, 'q:/|orders.created', 'x:/|orders.dlx', 'deadletter')?.rate, 0.5)
  assert.equal(edge(g, 'x:/|orders.dlx', 'q:/|orders.created.dlq', 'deadletter')?.rate, 0.5)
  assert.equal(edge(g, 'x:/|orders.dlx', 'q:/|orders.created.dlq', 'route'), undefined)
  const dlq = node(g, 'q:/|orders.created.dlq')!
  assert.equal(dlq.dlq, true)
  assert.equal(dlq.tone, 'warning')
  // Idle system exchanges with no edges are dropped; the default exchange too.
  assert.equal(node(g, 'x:/|amq.topic'), undefined)
  assert.equal(node(g, 'x:/|'), undefined)
  assert.equal(g.totals.publishRate, 14.5)
})

test('detailed rates mode: incoming/outgoing give exact edges', () => {
  const details = [{
    name: 'orders', vhost: '/',
    incoming: [{ channel_details: { name: 'c1 (1)', connection_name: 'c1' }, stats: { publish_details: rate(7) } }, { channel_details: { name: 'c2 (1)', connection_name: 'c2' }, stats: { publish_details: rate(3) } }],
    outgoing: [{ queue: { name: 'orders.created', vhost: '/' }, stats: { publish_details: rate(9.5) } }]
  }]
  const g = buildFlow(normalizeFlowInput(base({ details, ratesMode: 'detailed' })), { ...opts, groupBy: 'none' })
  assert.equal(g.exact, true)
  assert.equal(g.notice, undefined)
  assert.deepEqual(edge(g, 'p:checkout-api', 'x:/|orders', 'publish'), { from: 'p:checkout-api', to: 'x:/|orders', rate: 7, kind: 'publish' })
  assert.equal(edge(g, 'p:payment-gateway', 'x:/|orders', 'publish')?.rate, 3)
  // What details did not explain is still estimated: checkout-api's other 3/s go to payments.
  assert.equal(edge(g, 'p:checkout-api', 'x:/|payments', 'publish')?.rate, 3)
  assert.equal(edge(g, 'p:checkout-api', 'x:/|payments', 'publish')?.estimated, true)
  const route = edge(g, 'x:/|orders', 'q:/|orders.created', 'route')!
  assert.equal(route.rate, 9.5)
  assert.equal(route.estimated, undefined)
})

test('rates_mode none: bindings with zero rates and a notice', () => {
  const strip = (list: Record<string, unknown>[]) => list.map(({ message_stats: _, ...rest }) => rest)
  const raw = base({ ratesMode: 'none' })
  const g = buildFlow(normalizeFlowInput({ ...raw, queues: strip(raw.queues as never), exchanges: strip(raw.exchanges as never), channels: strip(raw.channels as never) }), { ...opts, groupBy: 'none' })
  assert.match(g.notice ?? '', /rates_mode = none/)
  assert.equal(g.ratesMode, 'none')
  assert.ok(edge(g, 'x:/|orders', 'q:/|orders.created', 'route'))
  assert.ok(g.edges.every(e => e.rate === 0))
  assert.equal(g.nodes.some(n => n.kind === 'producer'), false)
  assert.ok(edge(g, 'x:/|orders.dlx', 'q:/|orders.created.dlq', 'deadletter'))
})

test('default-exchange dead letters go straight to the DLQ, without a second route edge', () => {
  const input: FlowInput = normalizeFlowInput({
    queues: [
      { name: 'jobs', vhost: '/', messages: 2, arguments: { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'jobs.dlq' }, message_stats: { publish_details: rate(1) } },
      { name: 'jobs.dlq', vhost: '/', messages: 5, arguments: {}, message_stats: { publish_details: rate(0.2) } }
    ],
    ratesMode: 'basic'
  })
  const g = buildFlow(input, { ...opts, groupBy: 'none' })
  assert.equal(edge(g, 'q:/|jobs', 'q:/|jobs.dlq', 'deadletter')?.rate, 0.2)
  assert.equal(edge(g, 'x:/|', 'q:/|jobs.dlq'), undefined)
  assert.equal(edge(g, 'x:/|', 'q:/|jobs', 'route')?.rate, 1, 'publishes with no binding came through the default exchange')
  assert.equal(node(g, 'q:/|jobs.dlq')?.dlq, true)
})

test('thresholds set queue tones', () => {
  const g = buildFlow(normalizeFlowInput({ queues: [
    { name: 'a', vhost: '/', messages: 1500 }, { name: 'b', vhost: '/', messages: 20000 }, { name: 'c', vhost: '/', messages: 5 }
  ] }), opts)
  assert.deepEqual(g.nodes.map(n => n.tone), ['warning', 'danger', 'neutral'])
})

test('node budget never hides any kind or emits more nodes', () => {
  const kinds = ['producer', 'exchange', 'queue', 'consumer'] as const
  const nodes: FlowNode[] = kinds.flatMap(kind => Array.from({ length: 55 }, (_, i): FlowNode => ({
    id: `${kind}:${i}`, kind, label: String(i), rateIn: i
  })))
  const edges: FlowEdge[] = [{ from: 'exchange:0', to: 'queue:0', rate: 2, kind: 'route' }]
  for (const groupBy of ['prefix', 'none'] as const) {
    const t = truncate(nodes, edges, 8, new Set(), groupBy)
    assert.equal(t.truncated, false)
    assert.equal(t.nodes.length, nodes.length)
    assert.ok(t.nodes.every(n => !n.more && !n.id.startsWith('more:')))
    assert.deepEqual(t.edges, edges)
    assert.deepEqual(t.nodes.map(n => n.kind), kinds.flatMap(k => Array(55).fill(k)))
  }
})

test('same input gives the same graph; ids stay stable as rates change', () => {
  const a = demoGraph(10, { groupBy: 'none' }), b = demoGraph(10, { groupBy: 'none' })
  assert.deepEqual(a, b)
  const later = demoGraph(25, { groupBy: 'none' }, a.nodes.map(n => n.id))
  assert.deepEqual(later.nodes.map(n => n.id), a.nodes.map(n => n.id))
})

test('busy exchanges are picked busiest first and capped', () => {
  const ex = normalizeFlowInput({ exchanges: Array.from({ length: 40 }, (_, i) => ({ name: `x${i}`, vhost: '/', message_stats: { publish_in_details: rate(i % 3 === 0 ? 0 : i) } })) }).exchanges
  const { pick, skipped } = busyExchanges(ex, 10)
  assert.equal(pick.length, 10)
  assert.equal(pick[0].name, 'x38')
  assert.equal(skipped, 26 - 10)
})

test('tap targets for nodes and edges', () => {
  const g = demoGraph(5, { groupBy: 'none' })
  assert.deepEqual(tapTargetOf(g, { node: 'x:/|orders' }), { vhost: '/', exchange: 'orders' })
  assert.deepEqual(tapTargetOf(g, { node: 'q:/|payments.capture' }), { vhost: '/', queue: 'payments.capture' })
  assert.equal(tapTargetOf(g, { node: 'p:checkout-api' }), null)
  assert.deepEqual(tapTargetOf(g, { edge: { from: 'x:/|orders', to: 'q:/|orders.created', rate: 1, kind: 'route' } }), { vhost: '/', exchange: 'orders', queue: 'orders.created' })
  assert.deepEqual(tapTargetOf(g, { edge: { from: 'p:checkout-api', to: 'x:/|orders', rate: 1, kind: 'publish' } }), { vhost: '/', exchange: 'orders' })
  assert.deepEqual(tapTargetOf(g, { edge: { from: 'q:/|orders.created', to: 'c:fulfillment-worker', rate: 1, kind: 'deliver' } }), { vhost: '/', queue: 'orders.created' })
  assert.deepEqual(tapTargetOf(g, { edge: { from: 'q:/|inventory.reserve', to: 'q:/|inventory.reserve.dlq', rate: 0, kind: 'deadletter' } }), { vhost: '/', queue: 'inventory.reserve.dlq' })
})

test('helpers: topic matching and maxNodes clamping', () => {
  assert.ok(topicMatches('order.*', 'order.created'))
  assert.ok(topicMatches('stock.#', 'stock'))
  assert.ok(topicMatches('#', 'a.b.c'))
  assert.ok(!topicMatches('order.*', 'order.created.eu'))
  assert.equal(clampMaxNodes(undefined), 40)
  assert.equal(clampMaxNodes(2), 8)
  assert.equal(clampMaxNodes(1e6), 200)
})

test('the fictional demo broker builds a full, exact graph', () => {
  const g = demoGraph(12, { groupBy: 'none' })
  assert.equal(g.exact, true)
  assert.equal(g.truncated, false)
  for (const kind of ['producer', 'exchange', 'queue', 'consumer'] as const) assert.ok(g.nodes.some(n => n.kind === kind), kind)
  assert.ok(g.edges.some(e => e.kind === 'deadletter'))
  assert.ok(demoInput(12).queues.every(q => !/real|prod/i.test(q.name)))
  const small = demoGraph(12, { maxNodes: 12, groupBy: 'none' })
  assert.deepEqual(small, g)
})

const groupOpts = { ...opts, dlqPattern: 'dlq$' }
const groupedInput = () => normalizeFlowInput({
  queues: [
    ...Array.from({ length: 12 }, (_, i) => ({ name: i === 0 ? 'alpha.dlq' : `alpha:${i}`, vhost: '/', messages: i + 1, consumers: 2, message_stats: { publish_details: rate(i + 1), deliver_get_details: rate(1) } })),
    { name: 'beta.one', vhost: '/', messages: 20000 },
    { name: 'beta.two', vhost: '/', messages: 1 },
    { name: 'solo.one', vhost: '/', messages: 1 }
  ],
  ratesMode: 'basic'
})

test('prefix grouping is independent of budget; none shows all queues', () => {
  const input = groupedInput()
  const plain = buildFlow(input, { ...groupOpts, maxNodes: 8, groupBy: 'none' })
  assert.equal(plain.truncated, false)
  assert.equal(plain.nodes.filter(n => n.kind === 'queue').length, 15)
  assert.ok(plain.nodes.every(n => !n.group && !n.groupId && !n.more))
  const grouped = buildFlow(input, { ...groupOpts, maxNodes: 8 })
  assert.deepEqual(grouped, buildFlow(input, { ...groupOpts, maxNodes: 200 }))
  assert.equal(grouped.totals.nodes, plain.totals.nodes)
  assert.equal(grouped.truncated, true)
  assert.equal(grouped.nodes.filter(n => n.kind === 'queue').length, 3)
  assert.ok(grouped.nodes.every(n => !n.more && !n.id.startsWith('more:')))
})

test('group header aggregates queues, reflects hidden loaded DLQ and merges hidden edges', () => {
  const g = buildFlow(groupedInput(), { ...groupOpts, maxNodes: 8 })
  const h = node(g, 'g:/|alpha')!
  assert.equal(h.kind, 'queue')
  assert.equal(h.label, 'alpha.*')
  assert.equal(h.sub, '12 queues')
  assert.equal(h.vhost, '/')
  assert.equal(h.name, undefined)
  assert.equal(h.depth, 78)
  assert.equal(h.rateIn, 78)
  assert.equal(h.rateOut, 12)
  assert.equal(h.consumers, 24)
  assert.equal(h.dlq, true)
  assert.equal(h.tone, 'danger')
  assert.equal(h.group?.count, 12)
  assert.equal(h.group?.prefix, 'alpha')
  assert.deepEqual(h.group?.members.map(m => m.depth), Array.from({ length: 12 }, (_, i) => 12 - i))
  assert.deepEqual(h.group?.members.filter(m => m.shown).map(m => m.name), [])
  assert.equal(node(g, 'q:/|alpha.dlq'), undefined)
  assert.equal(edge(g, 'x:/|', h.id)?.rate, 78)
  assert.equal(edge(g, 'x:/|', 'q:/|alpha.dlq'), undefined)
  assert.equal(tapTargetOf(g, { node: h.id }), null)
  assert.equal(tapTargetOf(g, { edge: edge(g, 'x:/|', h.id)! }), null)
  assert.ok(!g.nodes.some(n => n.id === 'g:/|solo'))
  assert.ok(g.nodes.indexOf(node(g, 'g:/|beta')!) < g.nodes.indexOf(h))
})

test('expand shows every member; legacy star has identical behavior', () => {
  const input = groupedInput()
  const all = buildFlow(input, { ...groupOpts, maxNodes: 8, expand: ['g:/|alpha'] })
  assert.deepEqual(all, buildFlow(input, { ...groupOpts, maxNodes: 8, expand: ['g:/|alpha*'] }))
  assert.equal(all.nodes.filter(n => n.groupId === 'g:/|alpha').length, 12)
  assert.ok(node(all, 'g:/|alpha')?.group?.members.every(m => m.shown))
  assert.equal(edge(all, 'x:/|', 'g:/|alpha'), undefined)
  assert.equal(edge(all, 'x:/|', 'q:/|alpha.dlq')?.rate, 1)
  assert.equal(all.truncated, true)
  const expanded = buildFlow(input, { ...groupOpts, expand: ['g:/|alpha', 'g:/|beta'] })
  assert.equal(expanded.truncated, false)
  assert.equal(expanded.nodes.filter(n => n.groupId).length, 14)
})

test('all headers remain visible and are ordered by tone, depth and sticky preference', () => {
  const input = normalizeFlowInput({ queues: Array.from({ length: 20 }, (_, i) => ({ name: `g${Math.floor(i / 2)}.${i}`, vhost: '/', messages: i * 1000 })) })
  const g = buildFlow(input, { ...groupOpts, maxNodes: 8 })
  assert.deepEqual(g.nodes.filter(n => n.group).map(n => n.id), Array.from({ length: 10 }, (_, i) => `g:/|g${9-i}`))
  assert.equal(g.nodes.length, 10)
  const sticky = buildFlow(input, { ...groupOpts, previous: ['g:/|g8'] })
  assert.equal(sticky.nodes[0].id, 'g:/|g8')
})
