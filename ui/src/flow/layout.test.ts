import { assert, test } from 'orca/testing'
import type { FlowEdge, FlowNode } from '../flow-model'
import { computeLayout, compact, ease, edgeWidth, hitEdge, hitNode, hitShowAll, orderColumns, particleDensity, pointAt, visibleGraph, ParticleField, MAX_PARTICLES, PARTICLE_SPEED } from './layout'
import { demoGraph } from './fixtures'

const n = (id: string, kind: FlowNode['kind'], extra: Partial<FlowNode> = {}): FlowNode => ({ id, kind, label: id, ...extra })

test('density grows with log(rate), speed is constant, width is capped', () => {
  assert.equal(particleDensity(0), 0)
  assert.ok(particleDensity(0.1) > 0)
  assert.ok(particleDensity(100) > particleDensity(10))
  assert.ok(particleDensity(10_000) / particleDensity(100) < 2.1, 'log, not linear')
  assert.equal(edgeWidth(0), 1)
  assert.equal(edgeWidth(1e9), 4.5)
  assert.equal(PARTICLE_SPEED, 70)
})

test('columns run left to right by kind; empty kinds take no column', () => {
  const g = demoGraph(3)
  const layout = computeLayout(g.nodes, g.edges, 640)
  assert.deepEqual(layout.columns.map(c => c.kind), ['producer', 'exchange', 'queue', 'consumer'])
  const xs = layout.columns.map(c => c.x)
  assert.deepEqual(xs, [...xs].sort((a, b) => a - b))
  assert.ok(layout.columns.at(-1)!.x + layout.columns.at(-1)!.w <= 640)
  for (const e of layout.edges) assert.ok(e.length > 0)
  const two = computeLayout([n('x:/|a', 'exchange'), n('q:/|b', 'queue')], [{ from: 'x:/|a', to: 'q:/|b', rate: 1, kind: 'route' }], 400)
  assert.deepEqual(two.columns.map(c => c.kind), ['exchange', 'queue'])
})

test('order is sticky: kept nodes keep their slots, a newcomer lands next to its neighbour', () => {
  const nodes = [n('x:/|a', 'exchange'), n('x:/|b', 'exchange'), n('q:/|a1', 'queue'), n('q:/|b1', 'queue'), n('q:/|b2', 'queue')]
  const edges: FlowEdge[] = [
    { from: 'x:/|a', to: 'q:/|a1', rate: 5, kind: 'route' }, { from: 'x:/|b', to: 'q:/|b1', rate: 5, kind: 'route' }, { from: 'x:/|b', to: 'q:/|b2', rate: 5, kind: 'route' }
  ]
  const first = orderColumns(nodes, edges)
  assert.deepEqual(first.queue, ['q:/|a1', 'q:/|b1', 'q:/|b2'], 'queues follow their exchanges')
  // Rates change completely: the order stays.
  const swapped = edges.map(e => ({ ...e, rate: e.to === 'q:/|b2' ? 900 : 0 }))
  assert.deepEqual(orderColumns(nodes, swapped, first), first)
  // A new queue of exchange a goes next to a1, not to the end; "+N more" stays last.
  const more = [...nodes, n('q:/|a2', 'queue'), n('more:queue', 'queue', { more: 9 })]
  const next = orderColumns(more, [...edges, { from: 'x:/|a', to: 'q:/|a2', rate: 1, kind: 'route' }], first)
  assert.equal(next.queue.indexOf('q:/|a2') <= 1, true, next.queue.join())
  assert.equal(next.queue.at(-1), 'more:queue')
  assert.deepEqual(next.queue.filter(id => first.queue.includes(id)), first.queue)
})

test('hide idle drops idle nodes and zero-rate edges but keeps the selection', () => {
  const nodes = [n('x:/|a', 'exchange', { rateIn: 2 }), n('q:/|busy', 'queue', { rateIn: 2 }), n('q:/|idle', 'queue'), n('q:/|deep', 'queue', { depth: 4 })]
  const edges: FlowEdge[] = [{ from: 'x:/|a', to: 'q:/|busy', rate: 2, kind: 'route' }, { from: 'x:/|a', to: 'q:/|idle', rate: 0, kind: 'route' }]
  const v = visibleGraph({ nodes, edges }, true)
  assert.deepEqual(v.nodes.map(x => x.id), ['x:/|a', 'q:/|busy', 'q:/|deep'])
  assert.equal(v.edges.length, 1)
  assert.ok(visibleGraph({ nodes, edges }, true, 'q:/|idle').nodes.some(x => x.id === 'q:/|idle'))
  assert.equal(visibleGraph({ nodes, edges }, false).nodes.length, 4)
})

test('hit tests find nodes and the nearest edge', () => {
  const g = demoGraph(3)
  const layout = computeLayout(g.nodes, g.edges, 640)
  const box = [...layout.boxes.values()][3]
  assert.equal(hitNode(layout.boxes.values(), box.x + 2, box.y + 2)?.id, box.id)
  const e = layout.edges[0]
  const [x, y] = pointAt(e, e.length / 2)
  assert.ok(hitEdge(layout.edges, x + 1, y + 1))
  assert.equal(hitEdge(layout.edges, -50, -50), null)
})

test('particles: dense where busy, none where idle, never above the cap', () => {
  const field = new ParticleField(() => 0.5)
  field.step(0.016, [{ key: 'busy', length: 300, rate: 500 }, { key: 'quiet', length: 300, rate: 0.5 }, { key: 'idle', length: 300, rate: 0 }])
  assert.ok(field.on('busy').length > field.on('quiet').length)
  assert.equal(field.on('idle').length, 0)
  for (let i = 0; i < 300; i++) field.step(1 / 60, [{ key: 'busy', length: 300, rate: 500 }])
  assert.ok(field.on('busy').every(s => s >= 0 && s < 300))
  assert.equal(field.on('quiet').length, 0, 'gone edges drop their particles')
  const many = Array.from({ length: 120 }, (_, i) => ({ key: `e${i}`, length: 400, rate: 5000 }))
  const capped = new ParticleField(() => 0.3)
  for (let i = 0; i < 120; i++) { capped.step(1 / 60, many); assert.ok(capped.count <= MAX_PARTICLES, String(capped.count)) }
})

test('easing converges and compact numbers stay short', () => {
  let v = 0
  for (let i = 0; i < 600; i++) v = ease(v, 10, 1 / 60)
  assert.equal(v, 10)
  assert.deepEqual([0, 0.04, 0.5, 3.25, 42, 1234, 56000, 2_500_000].map(compact), ['0', '0.04', '0.5', '3.3', '42', '1.2k', '56k', '2.5M'])
})

test('columns top-align even when queues are much taller', () => {
  const layout = computeLayout([n('p', 'producer'), n('q1', 'queue', { depth: 1000 }), n('q2', 'queue'), n('q3', 'queue'), n('c', 'consumer')], [], 800)
  assert.equal(layout.boxes.get('p')?.y, layout.boxes.get('q1')?.y)
  assert.equal(layout.boxes.get('c')?.y, layout.boxes.get('q1')?.y)
  assert.equal(layout.boxes.get('q1')?.h, 30)
})

test('group members are adjacent, indented and followed by the expanded show-all row', () => {
  const id = 'g:/|jobs'
  const nodes = [
    n(id, 'queue', { group: { prefix: 'jobs', count: 2, members: [
      { id: 'q1', name: 'jobs.a', depth: 2, tone: 'neutral', dlq: false, shown: true },
      { id: 'q2', name: 'jobs.b', depth: 1, tone: 'neutral', dlq: false, shown: false }
    ] } }),
    n('q1', 'queue', { groupId: id }),
    n('plain', 'queue')
  ]
  const collapsed = computeLayout(nodes, [], 800)
  assert.equal(collapsed.showAllRows.length, 0)
  const expanded = computeLayout(nodes, [], 800, collapsed.order, [id])
  assert.deepEqual(expanded.order.queue, [id, 'q1', 'plain'])
  const header = expanded.boxes.get(id)!
  const member = expanded.boxes.get('q1')!
  assert.equal(member.x - header.x, 14)
  assert.equal(member.h, 30)
  const row = expanded.showAllRows[0]
  assert.equal(row.label, '+1 more in jobs.* · show all')
  assert.equal(row.h, 22)
  assert.ok(row.y > member.y + member.h)
  assert.ok(expanded.boxes.get('plain')!.y > row.y + row.h)
  assert.equal(hitShowAll(expanded.showAllRows, row.x + 1, row.y + 1)?.groupId, id)
})
