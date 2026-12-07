import { assert, test } from 'orca/testing'
import { ApiError, type PeekedMessage } from './client'
import { createTapEngine, normalizeTarget, toTapMessage, fromTraceMessage, traceMatches, firehoseBinding, TAP_ARGUMENTS, type TapApi } from './tap'

/** An assert.rejects matcher: the error's code and, optionally, its message. */
const hasCode = (code: string, message?: RegExp) => (e: unknown) => (e as { code?: string }).code === code && (!message || message.test((e as Error).message))

type Call = [string, ...unknown[]]

/** A stand-in broker: exchanges by name, bindings per queue/exchange, a queue of messages per tap queue. */
function fakeApi(over: { exchanges?: Record<string, string>; sourceBindings?: Record<string, Record<string, unknown>[]>; bindingsOf?: Record<string, Record<string, unknown>[]>; messages?: PeekedMessage[]; stats?: Record<string, unknown>; tracing?: boolean } = {}) {
  const calls: Call[] = []
  const declared = new Set<string>()
  const api: TapApi = {
    exchange: async (vhost, name) => {
      calls.push(['exchange', vhost, name])
      const type = over.exchanges?.[name]
      if (!type) throw new ApiError('GET → 404 Not Found', 404)
      return { name, type }
    },
    exchangeBindings: async (_v, name) => (over.sourceBindings?.[name] ?? []),
    queueBindings: async (_v, name) => {
      const found = over.bindingsOf?.[name]
      if (!found) throw new ApiError('GET → 404 Not Found', 404)
      return found
    },
    declare: async (vhost, name, args, durable) => { calls.push(['declare', vhost, name, args, durable]); declared.add(name) },
    bind: async (vhost, exchange, queue, key, args) => { calls.push(['bind', vhost, exchange, queue, key, args]) },
    get: async (vhost, queue, count, truncate) => {
      calls.push(['get', vhost, queue, count, truncate])
      if (!declared.has(queue)) throw new ApiError('POST → 404 Not Found', 404)
      return (over.messages ?? []).splice(0, count)
    },
    queue: async () => over.stats ?? null,
    remove: async (vhost, name) => { calls.push(['remove', vhost, name]); if (!declared.delete(name)) throw new ApiError('DELETE → 404', 404) },
    tracing: async () => over.tracing === true,
    setTracing: async (vhost, on) => { calls.push(['tracing', vhost, on]); over.tracing = on }
  }
  return { api, calls, declared }
}

const binds = (calls: Call[]) => calls.filter(c => c[0] === 'bind').map(c => [c[2], c[4], c[5]])
const ids = () => { let n = 0; return () => `0000000${++n}`.slice(-8) }

const msg = (payload: string, extra: Partial<PeekedMessage> = {}): PeekedMessage => ({
  payload, payload_encoding: 'string', payload_bytes: new TextEncoder().encode(payload).length, redelivered: false,
  exchange: 'shop.events', routing_key: 'order.created', message_count: 0, properties: { content_type: 'application/json' }, ...extra
})

test('topic exchange: # by default, the given key otherwise; tap queue has the expiring arguments', async () => {
  const engine = createTapEngine({ random: ids() })
  const { api, calls } = fakeApi({ exchanges: { 'shop.events': 'topic' } })
  const r = await engine.start({ vhost: '/', exchange: 'shop.events' }, api)
  assert.deepEqual(r, { tapId: '00000001', queue: 'orca.tap.00000001', bindings: 1 })
  assert.deepEqual(binds(calls), [['shop.events', '#', {}]])
  const declare = calls.find(c => c[0] === 'declare')!
  assert.deepEqual(declare[3], { ...TAP_ARGUMENTS, 'x-orca-tap': true })
  assert.equal(declare[4], false)
  assert.deepEqual(TAP_ARGUMENTS, { 'x-expires': 60000, 'x-max-length': 1000, 'x-overflow': 'drop-head', 'x-queue-type': 'classic' })
  const r2 = await engine.start({ vhost: '/', exchange: 'shop.events', routingKey: 'order.*' }, api)
  assert.deepEqual(binds(calls).at(-1), ['shop.events', 'order.*', {}])
  await engine.stop(r.tapId); await engine.stop(r2.tapId)
})

test('fanout binds with an empty key; direct copies the existing keys or takes the given one', async () => {
  const engine = createTapEngine({ random: ids() })
  const { api, calls } = fakeApi({
    exchanges: { fan: 'fanout', pay: 'direct', empty: 'direct' },
    sourceBindings: { pay: [{ routing_key: 'capture' }, { routing_key: 'refund' }, { routing_key: 'capture' }] }
  })
  await engine.start({ vhost: '/', exchange: 'fan', routingKey: 'ignored' }, api)
  assert.deepEqual(binds(calls), [['fan', '', {}]])
  await engine.start({ vhost: '/', exchange: 'pay' }, api)
  assert.deepEqual(binds(calls).slice(1), [['pay', 'capture', {}], ['pay', 'refund', {}]])
  await engine.stopAll()
  await engine.start({ vhost: '/', exchange: 'pay', routingKey: 'refund' }, api)
  assert.deepEqual(binds(calls).at(-1), ['pay', 'refund', {}])
  await assert.rejects(() => engine.start({ vhost: '/', exchange: 'empty' }, api), hasCode('unsupported', /Give a routing key/))
  await engine.stopAll()
})

test('headers exchange copies binding arguments, takes a JSON match, and refuses without a pattern', async () => {
  const engine = createTapEngine({ random: ids() })
  const { api, calls } = fakeApi({
    exchanges: { hdr: 'headers', bare: 'headers' },
    sourceBindings: { hdr: [{ routing_key: '', arguments: { 'x-match': 'all', type: 'order', region: 'eu' } }], bare: [{ routing_key: '', arguments: { 'x-match': 'any' } }] }
  })
  await engine.start({ vhost: '/', exchange: 'hdr' }, api)
  assert.deepEqual(binds(calls), [['hdr', '', { 'x-match': 'all', type: 'order', region: 'eu' }]])
  await engine.start({ vhost: '/', exchange: 'hdr', routingKey: '{"x-match":"any","type":"refund"}' }, api)
  assert.deepEqual(binds(calls).at(-1), ['hdr', '', { 'x-match': 'any', type: 'refund' }])
  await assert.rejects(() => engine.start({ vhost: '/', exchange: 'bare' }, api), hasCode('unsupported'))
  await assert.rejects(() => engine.start({ vhost: '/', exchange: 'hdr', routingKey: 'order' }, api), hasCode('unsupported', /JSON/))
  await engine.stopAll()
})

test('queue target copies every binding except the default exchange; default-only is unsupported', async () => {
  const engine = createTapEngine({ random: ids() })
  const { api, calls } = fakeApi({
    bindingsOf: {
      'orders.created': [
        { source: '', routing_key: 'orders.created', arguments: {} },
        { source: 'shop.events', routing_key: 'order.created', arguments: {} },
        { source: 'audit', routing_key: '', arguments: { 'x-match': 'any', kind: 'order' } }
      ],
      'orders.created.dlq': [{ source: '', routing_key: 'orders.created.dlq', arguments: {} }]
    }
  })
  const r = await engine.start({ vhost: '/', queue: 'orders.created' }, api)
  assert.equal(r.bindings, 2)
  assert.deepEqual(binds(calls), [['shop.events', 'order.created', {}], ['audit', '', { 'x-match': 'any', kind: 'order' }]])
  await assert.rejects(() => engine.start({ vhost: '/', queue: 'orders.created.dlq' }, api),
    hasCode('unsupported', /through the default exchange, which accepts no extra bindings/))
  await assert.rejects(() => engine.start({ vhost: '/', queue: 'missing' }, api), hasCode('not_found'))
  await assert.rejects(() => engine.start({ vhost: '/', exchange: '' }, api), hasCode('unsupported'))
  assert.deepEqual(engine.list().taps.map(t => [t.targetQueue, t.queue]), [['orders.created', r.queue]])
  await engine.stopAll()
})

test('at most three taps; a fourth is refused with limit', async () => {
  const engine = createTapEngine({ random: ids() })
  const { api } = fakeApi({ exchanges: { x: 'topic' } })
  for (let i = 0; i < 3; i++) await engine.start({ vhost: '/', exchange: 'x' }, api)
  await assert.rejects(() => engine.start({ vhost: '/', exchange: 'x' }, api), hasCode('limit'))
  assert.equal(engine.size(), 3)
  await engine.stopAll()
  assert.equal(engine.size(), 0)
})

test('a failed bind deletes the tap queue; a rejected marker argument retries without it', async () => {
  const engine = createTapEngine({ random: ids() })
  const fake = fakeApi({ exchanges: { x: 'topic' } })
  const declares: unknown[][] = []
  const api: TapApi = {
    ...fake.api,
    declare: async (vhost, name, args, durable) => {
      declares.push([args, durable])
      if ('x-orca-tap' in args) throw new ApiError('PUT → 400 Bad Request', 400)
      return fake.api.declare(vhost, name, args, durable)
    },
    bind: async () => { throw new ApiError('POST → 403 Forbidden', 403) }
  }
  await assert.rejects(() => engine.start({ vhost: '/', exchange: 'x' }, api), /403/)
  assert.deepEqual(declares.map(d => [('x-orca-tap' in (d[0] as object)), d[1]]), [[true, false], [false, false]])
  assert.ok(fake.calls.some(c => c[0] === 'remove' && c[2] === 'orca.tap.00000001'))
  assert.equal(engine.size(), 0)
})

test('poll maps messages: seq, timestamp, base64 and truncation; it gets with ack_requeue_false semantics', async () => {
  let now = 1_000_000
  const engine = createTapEngine({ random: ids(), now: () => now })
  const big = 'x'.repeat(100)
  const messages = [
    msg('{"orderId":"ord_1"}', { properties: { content_type: 'application/json', timestamp: 1_764_000_000 } }),
    msg('AAEC', { payload_encoding: 'base64', payload_bytes: 3, redelivered: true, routing_key: 'blob' }),
    msg(big, { payload_bytes: 5000 })
  ]
  const { api, calls } = fakeApi({ exchanges: { x: 'topic' }, messages })
  const { tapId } = await engine.start({ vhost: 'shop', exchange: 'x' }, api)
  now = 2_000_000
  const r = await engine.poll(tapId, 10)
  assert.equal(r.active, true)
  assert.deepEqual(r.messages.map(m => m.seq), [1, 2, 3])
  assert.equal(r.messages[0].ts, 1_764_000_000_000)
  assert.equal(r.messages[1].ts, 2_000_000)
  assert.deepEqual([r.messages[1].payloadEncoding, r.messages[1].payload, r.messages[1].bytes, r.messages[1].truncated, r.messages[1].redelivered], ['base64', 'AAEC', 3, false, true])
  assert.deepEqual([r.messages[2].truncated, r.messages[2].bytes], [true, 5000])
  assert.equal(r.messages[0].truncated, false)
  const get = calls.find(c => c[0] === 'get')!
  assert.deepEqual(get.slice(1, 4), ['shop', 'orca.tap.00000001', 10])
  assert.equal(get[4], 50_000)
  const next = await engine.poll(tapId)
  assert.deepEqual(next, { messages: [], dropped: 0, active: true })
  assert.equal(calls.filter(c => c[0] === 'get').at(-1)![3], 50)
  await engine.poll(tapId, 999)
  assert.equal(calls.filter(c => c[0] === 'get').at(-1)![3], 200)
  await engine.stopAll()
})

test('dropped counts what x-max-length removed, never more than the stats show', async () => {
  const engine = createTapEngine({ random: ids() })
  const backlog = Array.from({ length: 5 }, (_, i) => msg(`m${i}`, { message_count: 4 - i + 1 }))
  const fake = fakeApi({ exchanges: { x: 'topic' }, messages: backlog, stats: { messages: 1, message_stats: { publish: 9 } } })
  const { tapId } = await engine.start({ vhost: '/', exchange: 'x' }, fake.api)
  const r = await engine.poll(tapId, 5)
  // 9 published, 1 still queued, 5 taken: 3 dropped.
  assert.equal(r.dropped, 3)
  const again = await engine.poll(tapId, 5)
  assert.equal(again.dropped, 0)
  await engine.stopAll()
})

test('a tap queue that is gone (404) reads as inactive and is forgotten', async () => {
  const engine = createTapEngine({ random: ids() })
  const fake = fakeApi({ exchanges: { x: 'topic' } })
  const { tapId, queue } = await engine.start({ vhost: '/', exchange: 'x' }, fake.api)
  fake.declared.delete(queue)
  assert.deepEqual(await engine.poll(tapId), { messages: [], dropped: 0, active: false })
  assert.equal(engine.size(), 0)
  await assert.rejects(() => engine.poll(tapId), hasCode('not_found'))
})

test('stop deletes the tap queue; stopping twice is fine', async () => {
  const engine = createTapEngine({ random: ids() })
  const fake = fakeApi({ exchanges: { x: 'topic' } })
  const { tapId, queue } = await engine.start({ vhost: 'v1', exchange: 'x' }, fake.api)
  assert.deepEqual(await engine.stop(tapId), { ok: true })
  assert.deepEqual(fake.calls.filter(c => c[0] === 'remove'), [['remove', 'v1', queue]])
  assert.deepEqual(await engine.stop(tapId), { ok: true })
  assert.equal(fake.declared.size, 0)
})

test('stopAll deletes every tap queue (deactivate, profile switch)', async () => {
  const engine = createTapEngine({ random: ids() })
  const fake = fakeApi({ exchanges: { x: 'topic', y: 'fanout' } })
  await engine.start({ vhost: '/', exchange: 'x' }, fake.api)
  await engine.start({ vhost: '/', exchange: 'y' }, fake.api)
  await engine.stopAll()
  assert.equal(engine.size(), 0)
  assert.equal(fake.calls.filter(c => c[0] === 'remove').length, 2)
  assert.equal(fake.declared.size, 0)
})

test('a tap without polls stops itself after the idle time', async () => {
  const logs: string[] = []
  const engine = createTapEngine({ random: ids(), idleMs: 30, log: m => logs.push(m) })
  const fake = fakeApi({ exchanges: { x: 'topic' } })
  const { tapId } = await engine.start({ vhost: '/', exchange: 'x' }, fake.api)
  await new Promise(r => setTimeout(r, 20))
  await engine.poll(tapId)
  await new Promise(r => setTimeout(r, 20))
  assert.equal(engine.size(), 1, 'a poll resets the idle timer')
  await new Promise(r => setTimeout(r, 40))
  assert.equal(engine.size(), 0)
  assert.equal(fake.declared.size, 0)
  assert.match(logs[0], /without a poll/)
})

test('targets are checked', () => {
  assert.throws(() => normalizeTarget({ vhost: '/', exchange: 'x', queue: 'q' }), /exactly one/)
  assert.throws(() => normalizeTarget({ vhost: '/' }), /exactly one/)
  assert.throws(() => normalizeTarget({ exchange: 'x' }), /vhost/)
  assert.throws(() => normalizeTarget({ vhost: '/', queue: 'orca.tap.ab12cd34' }), /live tap itself/)
  assert.deepEqual(normalizeTarget({ vhost: '/', queue: 'q', routingKey: 'k' }), { vhost: '/', queue: 'q' })
})

test('toTapMessage tolerates odd fields', () => {
  const m = toTapMessage({ payload: undefined, properties: null } as unknown as PeekedMessage, 7, 123)
  assert.deepEqual(m, { seq: 7, ts: 123, exchange: '', routingKey: '', redelivered: false, properties: {}, payload: '', payloadEncoding: 'string', bytes: 0, truncated: false })
})

// ---------------------------------------------------------------------------
// Firehose mode

const trace = (payload: string, headers: Record<string, unknown>): PeekedMessage => msg(payload, {
  exchange: 'amq.rabbitmq.trace', routing_key: 'publish.',
  properties: { headers: { exchange_name: '', routing_keys: ['email.send'], routed_queues: ['email.send'], properties: { content_type: 'application/json', message_id: 'm-1' }, node: 'rabbit@shop', ...headers } }
})

test('firehose needs confirmation and a valid mode', () => {
  assert.throws(() => normalizeTarget({ vhost: '/', queue: 'email.send', mode: 'firehose' }), hasCode('invalid_params', /confirmation/))
  assert.throws(() => normalizeTarget({ vhost: '/', queue: 'email.send', mode: 'spy' }), hasCode('invalid_params', /mode/))
  assert.deepEqual(normalizeTarget({ vhost: '/', queue: 'email.send', mode: 'firehose', confirmFirehose: true }), { vhost: '/', queue: 'email.send', mode: 'firehose', confirmFirehose: true })
  assert.deepEqual(normalizeTarget({ vhost: '/', queue: 'email.send', mode: 'binding' }), { vhost: '/', queue: 'email.send' })
})

test('firehose bindings: publish.<exchange>, publish. for the default exchange and default-exchange queues', () => {
  assert.equal(firehoseBinding({ vhost: '/', exchange: 'shop.events' }).binding.routingKey, 'publish.shop.events')
  assert.equal(firehoseBinding({ vhost: '/', exchange: '' }).binding.routingKey, 'publish.')
  assert.equal(firehoseBinding({ vhost: '/', exchange: 'amq.default' }).binding.routingKey, 'publish.')
  const q = firehoseBinding({ vhost: '/', queue: 'email.send' })
  assert.equal(q.binding.source, 'amq.rabbitmq.trace')
  assert.deepEqual(q.filter, { queue: 'email.send' })
})

test('trace messages read as the original message and filter by routed queue', () => {
  const t = trace('{"to":"a@example.test"}', {})
  const m = fromTraceMessage(t, 1, 5)
  assert.equal(m.exchange, '')
  assert.equal(m.routingKey, 'email.send')
  assert.deepEqual(m.properties, { content_type: 'application/json', message_id: 'm-1' })
  assert.equal(m.payload, '{"to":"a@example.test"}')
  assert.equal(traceMatches(t, { queue: 'email.send' }), true)
  assert.equal(traceMatches(trace('x', { routing_keys: ['search.index'], routed_queues: ['search.index'] }), { queue: 'email.send' }), false)
  assert.equal(traceMatches(trace('x', { routed_queues: undefined }), { queue: 'email.send' }), true)
})

test('firehose tap turns tracing on, binds the trace exchange, keeps matching messages, then restores tracing', async () => {
  const engine = createTapEngine({ random: ids() })
  const messages = [trace('one', {}), trace('other', { routing_keys: ['search.index'], routed_queues: ['search.index'] }), trace('two', {})]
  const { api, calls } = fakeApi({ messages, tracing: false })
  const r = await engine.start({ vhost: '/', queue: 'email.send', mode: 'firehose', confirmFirehose: true }, api)
  assert.deepEqual(calls.filter(c => c[0] === 'tracing'), [['tracing', '/', true]])
  assert.deepEqual(binds(calls), [['amq.rabbitmq.trace', 'publish.', {}]])
  assert.equal(engine.list().taps[0].mode, 'firehose')
  const polled = await engine.poll(r.tapId)
  assert.deepEqual(polled.messages.map(m => m.payload), ['one', 'two'])
  assert.deepEqual(polled.messages.map(m => m.seq), [1, 2])
  await engine.stop(r.tapId)
  assert.deepEqual(calls.filter(c => c[0] === 'tracing'), [['tracing', '/', true], ['tracing', '/', false]])
})

test('firehose leaves tracing on when it was already on, and while another firehose tap runs', async () => {
  const engine = createTapEngine({ random: ids() })
  const on = fakeApi({ tracing: true })
  const a = await engine.start({ vhost: '/', exchange: '', mode: 'firehose', confirmFirehose: true }, on.api)
  await engine.stop(a.tapId)
  assert.deepEqual(on.calls.filter(c => c[0] === 'tracing'), [])

  const off = fakeApi({ tracing: false })
  const b = await engine.start({ vhost: '/', exchange: '', mode: 'firehose', confirmFirehose: true }, off.api)
  const c = await engine.start({ vhost: '/', queue: 'email.send', mode: 'firehose', confirmFirehose: true }, off.api)
  await engine.stop(b.tapId)
  assert.deepEqual(off.calls.filter(x => x[0] === 'tracing'), [['tracing', '/', true]])
  await engine.stop(c.tapId)
  assert.deepEqual(off.calls.filter(x => x[0] === 'tracing'), [['tracing', '/', true], ['tracing', '/', false]])
})

test('default exchange in binding mode still explains the options, now including firehose', async () => {
  const engine = createTapEngine({ random: ids() })
  const { api } = fakeApi({ bindingsOf: { 'email.send': [{ source: '', routing_key: 'email.send', arguments: {} }] } })
  await assert.rejects(engine.start({ vhost: '/', exchange: '' }, api), hasCode('unsupported', /firehose mode/))
  await assert.rejects(engine.start({ vhost: '/', queue: 'email.send' }, api), hasCode('unsupported', /firehose mode/))
})
