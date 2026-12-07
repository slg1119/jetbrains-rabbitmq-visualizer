import { assert, test } from 'orca/testing'
import { normalizeTopology, routingTree, deadLetterTree, topicMatches, route, indexTopology, MAX_TREE_ITEMS, type Topology, type TopoItem } from './topology-model'

const q = (name: string, args: Record<string, unknown> = {}, messages = 0, consumers = 0, vhost = '/') => ({ name, vhost, arguments: args, messages, consumers })
const x = (name: string, type = 'direct', vhost = '/') => ({ name, vhost, type, internal: false })
const bind = (source: string, destination: string, routing_key: string, destination_type = 'queue', vhost = '/') => ({ source, destination, routing_key, destination_type, vhost })

function topo(): Topology {
  return normalizeTopology({
    exchanges: [x(''), x('events', 'topic'), x('fan', 'fanout'), x('dlx'), x('amq.direct')],
    bindings: [
      bind('', 'jobs', 'jobs'), bind('', 'jobs.dlq', 'jobs.dlq'), bind('', 'emails', 'emails'),
      bind('events', 'jobs', 'job.*'), bind('events', 'emails', 'mail.#'), bind('events', 'fan', 'all.#', 'exchange'),
      bind('fan', 'audit', ''), bind('fan', 'emails', ''),
      bind('dlx', 'emails.dlq', 'emails')
    ],
    queues: [
      q('jobs', { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'jobs.dlq' }, 5, 2),
      q('jobs.dlq', {}, 3),
      q('emails', { 'x-dead-letter-exchange': 'dlx', 'x-dead-letter-routing-key': 'emails' }, 1, 1),
      q('emails.dlq', {}, 0),
      q('audit', {}, 0, 1)
    ]
  }, null, 1)
}
const find = (items: TopoItem[], label: string): TopoItem | undefined => {
  for (const item of items) {
    if (item.label === label) return item
    const inner = find(item.children ?? [], label)
    if (inner) return inner
  }
}
const labels = (items: TopoItem[] | undefined) => (items ?? []).map(i => i.label)

test('normalizes queues with dead-letter arguments and drops what is not there', () => {
  const t = topo()
  assert.deepEqual(t.queues[0], { name: 'jobs', vhost: '/', messages: 5, consumers: 2, dlx: '', dlxRoutingKey: 'jobs.dlq' })
  assert.equal(t.queues[1].dlx, null)
  assert.equal(t.bindings.find(b => b.destination === 'fan')?.destinationType, 'exchange')
  const empty = normalizeTopology({ exchanges: null, bindings: 'x', queues: [{ arguments: [] }] }, '/', 2)
  assert.deepEqual(empty, { vhost: '/', exchanges: [], bindings: [], queues: [], fetchedAt: 2 })
})

test('topic matching follows AMQP * and # rules', () => {
  assert.ok(topicMatches('job.*', 'job.created'))
  assert.ok(!topicMatches('job.*', 'job.a.b'))
  assert.ok(topicMatches('mail.#', 'mail'))
  assert.ok(topicMatches('mail.#', 'mail.a.b'))
  assert.ok(topicMatches('#.end', 'a.b.end'))
  assert.ok(topicMatches('#', ''))
  assert.ok(!topicMatches('a.*.c', 'a.c'))
})

test('routing tree: exchange → routing key → destinations with counts; default exchange hidden', () => {
  const t = topo()
  const tree = routingTree(t)
  assert.deepEqual(labels(tree.items), ['(AMQP default)', 'amq.direct', 'dlx', 'events', 'fan'])
  const def = tree.items[0]
  assert.equal(def.children, undefined, 'implicit bindings omitted')
  assert.match(def.description ?? '', /3 implicit bindings hidden/)
  const events = find(tree.items, 'events')!
  assert.match(events.description ?? '', /topic · 3 bindings/)
  assert.deepEqual(labels(events.children), ['all.#', 'job.*', 'mail.#'])
  const jobs = find(events.children!, 'job.*')!.children![0]
  assert.equal(jobs.label, 'jobs')
  assert.equal(jobs.description, '5 msgs · 2 consumers')
  assert.deepEqual(tree.targets[jobs.key], { kind: 'queue', vhost: '/', name: 'jobs' })
  const fanDest = find(events.children!, 'all.#')!.children![0]
  assert.deepEqual(tree.targets[fanDest.key], { kind: 'exchange', vhost: '/', name: 'fan' })
  assert.equal(find(tree.items, '(any routing key)')?.children?.length, 2, 'fanout bindings under one key')
  assert.deepEqual(tree.targets[events.key], { kind: 'exchange', vhost: '/', name: 'events' })
  // Keys are unique across the whole tree.
  const keys: string[] = []
  const walk = (items: TopoItem[]) => items.forEach(i => { keys.push(i.key); walk(i.children ?? []) })
  walk(tree.items)
  assert.equal(new Set(keys).size, keys.length)
  assert.equal(tree.count, keys.length)
})

test('routing tree: the switch shows the default exchange with its implicit bindings', () => {
  const tree = routingTree(topo(), { showDefault: true })
  const def = tree.items[0]
  assert.equal(def.label, '(AMQP default)')
  assert.deepEqual(labels(def.children), ['emails', 'jobs', 'jobs.dlq'])
  assert.deepEqual(tree.targets[def.key], { kind: 'exchange', vhost: '/', name: '' })
})

test('routing tree filter narrows by exchange, routing key or destination name', () => {
  const t = topo()
  const byQueue = routingTree(t, { filter: 'audit' })
  assert.deepEqual(labels(byQueue.items), ['fan'])
  const byExchange = routingTree(t, { filter: 'EVENTS' })
  assert.deepEqual(labels(byExchange.items), ['events'])
  assert.equal(byExchange.items[0].children?.length, 3, 'a matching exchange keeps all its bindings')
  const byKey = routingTree(t, { filter: 'mail.' })
  assert.deepEqual(labels(byKey.items), ['events'])
  assert.match(byKey.items[0].description ?? '', /1 shown/)
  assert.ok(byKey.parents.includes(byKey.items[0].key))
  assert.deepEqual(routingTree(t, { filter: 'nothing-here' }).items, [])
  assert.deepEqual(labels(routingTree(t, { filter: 'amqp default' }).items), ['(AMQP default)'])
})

test('dead-letter chains resolve the DLX (default and named) to the DLQ with its message count', () => {
  const tree = deadLetterTree(topo())
  assert.equal(tree.chains, 2)
  assert.deepEqual(labels(tree.items), ['emails', 'jobs'], 'queues without a DLX are hidden')
  const jobsHop = tree.items[1].children![0]
  assert.equal(jobsHop.label, '→ (AMQP default)')
  assert.equal(jobsHop.description, 'key jobs.dlq')
  const dlq = jobsHop.children![0]
  assert.equal(dlq.label, 'jobs.dlq')
  assert.match(dlq.description ?? '', /^⚠ DLQ · 3 msgs waiting/)
  assert.equal(dlq.icon, 'warning')
  assert.deepEqual(tree.targets[dlq.key], { kind: 'queue', vhost: '/', name: 'jobs.dlq' })
  const emailsDlq = tree.items[0].children![0].children![0]
  assert.equal(emailsDlq.label, 'emails.dlq')
  assert.equal(emailsDlq.icon, 'database')
  assert.deepEqual(tree.targets[tree.items[0].children![0].key], { kind: 'exchange', vhost: '/', name: 'dlx' })
  assert.deepEqual(tree.loaded, [{ vhost: '/', name: 'jobs.dlq', messages: 3 }])
})

test('dead-letter chains follow onward hops and stop at cycles', () => {
  const t = normalizeTopology({
    exchanges: [x('')],
    bindings: [],
    queues: [
      q('a', { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'b' }),
      q('b', { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'c' }, 4),
      q('c', { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'a' }),
      q('self', { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'self' }, 1)
    ]
  }, null, 0)
  const tree = deadLetterTree(t)
  const a = tree.items.find(i => i.label === 'a')!
  const b = a.children![0].children![0]
  assert.equal(b.label, 'b')
  const c = b.children![0].children![0]
  assert.equal(c.label, 'c')
  const back = c.children![0].children![0]
  assert.equal(back.label, 'a')
  assert.equal(back.icon, 'refresh')
  assert.match(back.description ?? '', /cycle/)
  assert.equal(back.children, undefined, 'the cycle ends the chain')
  const self = tree.items.find(i => i.label === 'self')!
  assert.match(self.children![0].children![0].description ?? '', /cycle/)
  assert.deepEqual(tree.loaded.map(l => l.name), ['b', 'self'])
  // The filter keeps a chain when any queue on it matches.
  assert.deepEqual(labels(deadLetterTree(t, { filter: 'c' }).items), ['a', 'b', 'c'])
})

test('dead-letter chains explain missing targets and the original routing key', () => {
  const t = normalizeTopology({
    exchanges: [x(''), x('topic.dlx', 'topic')],
    bindings: [bind('topic.dlx', 'dead.all', '#'), bind('topic.dlx', 'dead.jobs', 'jobs.*')],
    queues: [
      q('gone', { 'x-dead-letter-exchange': 'nope' }),
      q('orig', { 'x-dead-letter-exchange': '' }),
      q('lost', { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'missing.dlq' }),
      q('topical', { 'x-dead-letter-exchange': 'topic.dlx', 'x-dead-letter-routing-key': 'jobs.x' }),
      q('anykey', { 'x-dead-letter-exchange': 'topic.dlx' }),
      q('dead.all'), q('dead.jobs', {}, 2)
    ]
  }, null, 0)
  const tree = deadLetterTree(t)
  const child = (name: string) => tree.items.find(i => i.label === name)!.children![0]
  assert.match(child('gone').children![0].label, /does not exist/)
  assert.match(child('orig').children![0].label, /original routing key/)
  assert.equal(child('orig').description, 'original routing key')
  assert.match(child('lost').children![0].description ?? '', /not found/)
  assert.deepEqual(labels(child('topical').children), ['dead.all', 'dead.jobs'])
  const possible = child('anykey').children!
  assert.equal(possible.length, 2)
  assert.ok(possible.every(p => /if the key matches/.test(p.description ?? '')))
})

test('route follows exchange-to-exchange bindings without looping', () => {
  const t = normalizeTopology({
    exchanges: [x('a', 'fanout'), x('b', 'fanout')],
    bindings: [bind('a', 'b', '', 'exchange'), bind('b', 'a', '', 'exchange'), bind('b', 'q1', '')],
    queues: [q('q1')]
  }, null, 0)
  const r = route(indexTopology(t), '/', 'a', 'k')
  assert.deepEqual(r.deliveries.map(d => d.name), ['q1'])
  assert.equal(r.missingExchange, false)
})

test('trees stop at the item cap and say so', () => {
  const queues = Array.from({ length: 900 }, (_, i) => q(`q${i}`))
  const t = normalizeTopology({ exchanges: [x('big', 'fanout')], bindings: queues.map(z => bind('big', z.name, `k${z.name}`)), queues }, null, 0)
  const tree = routingTree(t)
  assert.equal(tree.truncated, true)
  assert.ok(tree.count <= MAX_TREE_ITEMS)
})
