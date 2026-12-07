import { assert, mockHost, mountWorker, test } from 'orca/testing'
import * as main from '../worker'

type Message = { payload: string; payload_encoding: 'string' | 'base64'; properties: Record<string, unknown>; routing_key?: string }
type Call = { method: string; path: string; body: Record<string, unknown> | undefined }

/**
 * A tiny in-memory broker behind a stubbed fetch: queues hold messages, `/get` takes them, publish
 * to the default exchange appends to the queue named by the routing key. Unknown GETs answer [].
 */
function fakeBroker(opts: { queues: Record<string, Message[]>; shovels?: boolean; failPublish?: (call: Call, n: number) => boolean }) {
  const original = globalThis.fetch
  const calls: Call[] = []
  let publishes = 0
  const json = (data: unknown, status = 200) => new Response(data === null ? '' : JSON.stringify(data), { status, statusText: status === 404 ? 'Not Found' : 'OK' })
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input))
    const method = init?.method ?? 'GET'
    const call: Call = { method, path: url.pathname, body: typeof init?.body === 'string' ? JSON.parse(init.body) : undefined }
    const parts = url.pathname.split('/').map(decodeURIComponent)
    if (url.pathname === '/api/overview') return json({})
    if (method === 'GET' && /^\/api\/queues(\/[^/]+)?$/.test(url.pathname)) {
      return json(Object.entries(opts.queues).map(([name, q]) => ({ name, vhost: '/', messages: q.length, messages_ready: q.length, arguments: {} })))
    }
    calls.push(call)
    if (url.pathname === '/api/shovels') return opts.shovels ? json([]) : json({ error: 'Object Not Found', reason: 'Not Found' }, 404)
    if (method === 'GET' && parts[1] === 'api' && parts[2] === 'shovels') return json([])
    if (parts[2] === 'parameters' && parts[3] === 'shovel') return method === 'PUT' ? json(null, 201) : json({ error: 'not found' }, 404)
    if (parts[2] === 'queues' && parts.length === 5 && method === 'GET') {
      const q = opts.queues[parts[4]]
      return q ? json({ name: parts[4], vhost: '/', messages: q.length, messages_ready: q.length }) : json({ error: 'Object Not Found', reason: 'Not Found' }, 404)
    }
    if (parts[2] === 'queues' && parts[5] === 'get' && method === 'POST') {
      const q = opts.queues[parts[4]] ?? []
      const count = Number(call.body?.count ?? 1)
      const taken = call.body?.ackmode === 'ack_requeue_false' ? q.splice(0, count) : q.slice(0, count)
      return json(taken.map((m, i) => ({ ...m, payload_bytes: m.payload.length, redelivered: false, exchange: '', routing_key: m.routing_key ?? parts[4], message_count: q.length - (call.body?.ackmode === 'ack_requeue_false' ? 0 : i + 1) })))
    }
    if (parts[2] === 'exchanges' && parts[5] === 'publish' && method === 'POST') {
      publishes++
      if (opts.failPublish?.(call, publishes)) return json({ error: 'internal', reason: 'boom' }, 500)
      const q = opts.queues[String(call.body?.routing_key)]
      if (!q) return json({ routed: false })
      q.push({ payload: String(call.body?.payload), payload_encoding: call.body?.payload_encoding as 'string' | 'base64', properties: call.body?.properties as Record<string, unknown> })
      return json({ routed: true })
    }
    return method === 'GET' ? json([]) : json(null)
  }
  return { calls, restore: () => { globalThis.fetch = original } }
}

const dead = (i: number): Message => ({
  payload: i === 2 ? btoa('\u0000binary') : `{"n":${i}}`,
  payload_encoding: i === 2 ? 'base64' : 'string',
  properties: { delivery_mode: 2, content_type: 'application/json', headers: { 'x-death': [{ count: 1, queue: 'src', reason: 'rejected' }], 'x-first-death-reason': 'rejected', tenant: 'acme' } }
})

test('redrive republishes N messages to the target with stripped headers and the original encoding', async () => {
  const queues = { dlq: [0, 1, 2, 3, 4].map(dead), src: [] as Message[] }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.redrive', { vhost: '/', from: 'dlq', to: 'src', count: 3, stripXDeath: true })
    assert.deepEqual(result, { moved: 3, failed: 0, returned: 0, method: 'republish' })
    assert.equal(queues.dlq.length, 2)
    assert.equal(queues.src.length, 3)
    const gets = broker.calls.filter(c => c.path.endsWith('/get'))
    assert.equal(gets.length, 1)
    assert.equal(gets[0].body?.ackmode, 'ack_requeue_false')
    assert.equal(gets[0].body?.count, 3)
    assert.equal('truncate' in (gets[0].body ?? {}), false, 'whole payloads')
    const publishes = broker.calls.filter(c => c.path.endsWith('/publish'))
    assert.equal(publishes.length, 3)
    assert.equal(publishes.every(c => c.path === '/api/exchanges/%2F/amq.default/publish' && c.body?.routing_key === 'src'), true)
    assert.equal(publishes[2].body?.payload_encoding, 'base64')
    assert.equal(publishes[2].body?.payload, btoa('\u0000binary'))
    assert.deepEqual(publishes[0].body?.properties, { delivery_mode: 2, content_type: 'application/json', headers: { tenant: 'acme' } })
    // Without stripping, x-death stays.
    await worker.request('rmq.redrive', { vhost: '/', from: 'dlq', to: 'src', count: 'all', stripXDeath: false })
    assert.equal(queues.dlq.length, 0)
    assert.ok((queues.src[3].properties.headers as Record<string, unknown>)['x-death'])
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('a publish failure mid-batch returns the rest to the source queue', async () => {
  const queues = { dlq: [0, 1, 3, 4, 5].map(dead), src: [] as Message[] }
  // The third publish to src fails; the returns to dlq succeed.
  const broker = fakeBroker({ queues, failPublish: (call, n) => call.body?.routing_key === 'src' && n === 3 })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.redrive', { vhost: '/', from: 'dlq', to: 'src', count: 'all', stripXDeath: true })
    assert.equal(result.moved, 2)
    assert.equal(result.failed, 3)
    assert.equal(result.returned, 3)
    assert.match(result.error ?? '', /500/)
    assert.equal(queues.src.length, 2)
    assert.equal(queues.dlq.length, 3, 'nothing lost')
    assert.deepEqual(queues.dlq.map(m => m.payload), ['{"n":3}', '{"n":4}', '{"n":5}'])
    // Returned messages keep their x-death headers.
    assert.ok((queues.dlq[0].properties.headers as Record<string, unknown>)['x-death'])
  } finally { await worker.deactivate(); broker.restore() }
})

test('redrive uses a dynamic shovel when the shovel plugin answers', async () => {
  const queues = { dlq: [0, 1, 3, 4, 5].map(dead), src: [] as Message[] }
  const broker = fakeBroker({ queues, shovels: true })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.redrive', { vhost: '/', from: 'dlq', to: 'src', count: 3, stripXDeath: false })
    assert.equal(result.method, 'shovel')
    const put = broker.calls.find(c => c.method === 'PUT' && c.path.startsWith('/api/parameters/shovel/%2F/'))
    assert.ok(put, 'PUT shovel parameter')
    const value = put.body?.value as Record<string, unknown>
    assert.equal(value['src-queue'], 'dlq')
    assert.equal(value['dest-queue'], 'src')
    assert.equal(value['src-delete-after'], 3)
    assert.equal(value['ack-mode'], 'on-confirm')
    assert.equal(value['src-uri'], 'amqp:///%2F')
    assert.ok(broker.calls.some(c => c.method === 'GET' && c.path === '/api/shovels/%2F'), 'polled shovel status')
    assert.ok(broker.calls.some(c => c.method === 'DELETE' && c.path === put.path), 'deleted the parameter')
    assert.equal(broker.calls.some(c => c.path.endsWith('/get')), false, 'no republish')
    // stripXDeath falls back to republish even with shovels.
    const stripped = await worker.request('rmq.redrive', { vhost: '/', from: 'dlq', to: 'src', count: 1, stripXDeath: true })
    assert.equal(stripped.method, 'republish')
  } finally { await worker.deactivate(); broker.restore() }
})

test('redrive targets detect the source; bad input and a missing target are refused', async () => {
  const queues = { 'jobs.dlq': [dead(0)], jobs: [] as Message[], other: [] as Message[] }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main)
  try {
    const info = await worker.request('rmq.redriveTargets', { vhost: '/', queue: 'jobs.dlq' })
    assert.deepEqual(info, { queues: ['jobs', 'other'], suggested: 'jobs', reason: 'name', shovel: false })
    const missing = await worker.request('rmq.redrive', { vhost: '/', from: 'jobs.dlq', to: 'gone', count: 1, stripXDeath: true }).catch(e => e)
    assert.equal(missing.code, 'invalid_params')
    assert.equal(queues['jobs.dlq'].length, 1)
    const same = await worker.request('rmq.redrive', { vhost: '/', from: 'jobs', to: 'jobs', count: 1, stripXDeath: true }).catch(e => e)
    assert.equal(same.code, 'invalid_params')
    const tooMany = await worker.request('rmq.redrive', { vhost: '/', from: 'jobs.dlq', to: 'jobs', count: 20000, stripXDeath: true }).catch(e => e)
    assert.equal(tooMany.code, 'invalid_params')
  } finally { await worker.deactivate(); broker.restore() }
})

test('search fetch asks for up to 500 requeued messages with trimmed payloads', async () => {
  const queues = { jobs: Array.from({ length: 600 }, (_, i) => dead(i === 2 ? 0 : i)) }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.searchFetch', { vhost: '/', queue: 'jobs', count: 900 })
    const get = broker.calls.find(c => c.path.endsWith('/get'))
    assert.equal(get?.body?.count, 500)
    assert.equal(get?.body?.ackmode, 'ack_requeue_true')
    assert.equal(typeof get?.body?.truncate, 'number')
    assert.equal(result.messages.length, 500)
    assert.equal(queues.jobs.length, 600)
  } finally { await worker.deactivate(); broker.restore() }
})

test('peek of 100 large messages stays under the 1 MiB answer cap and marks trimmed payloads', async () => {
  // The fake broker ignores `truncate`, like a server that hands back whole 50 KB payloads.
  const big = (i: number): Message => i === 7 ? { payload: btoa('x'.repeat(40_000)), payload_encoding: 'base64', properties: {} }
    : i === 8 ? { payload: '{"small":true}', payload_encoding: 'string', properties: {} }
    : { payload: (i % 2 ? '"quoted\\\\" ' : '한글 ').repeat(10_000), payload_encoding: 'string', properties: { headers: { i } } }
  const queues = { jobs: Array.from({ length: 100 }, (_, i) => big(i)) }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.peek', { vhost: '/', queue: 'jobs', count: 100, requeue: true })
    const size = new TextEncoder().encode(JSON.stringify(result)).length
    assert.ok(size <= 900 * 1024, `answer is ${size} bytes`)
    assert.equal(result.messages.length, 100)
    assert.equal(result.remaining, 100)
    const small = result.messages[8]
    assert.equal(small.payload, '{"small":true}')
    assert.equal(small.payloadTruncated, undefined)
    const trimmed = result.messages.filter(m => m.payloadTruncated)
    assert.equal(trimmed.length, 99)
    assert.equal(result.messages[0].bytes, queues.jobs[0].payload.length, 'bytes keeps the original size')
    assert.ok(result.messages[0].payload.length > 1000, 'the space is shared, not wasted')
    assert.ok(queues.jobs[0].payload.startsWith(result.messages[0].payload), 'a prefix of the original')
    const b64 = result.messages[7]
    assert.equal(b64.encoding, 'base64')
    assert.equal(b64.payload.length % 4, 0, 'base64 stays decodable')
    assert.ok(atob(b64.payload).startsWith('xxxx'))
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('readOnly refuses redrive and search fetch and sends nothing', async () => {
  const queues = { dlq: [dead(0)], src: [] as Message[] }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
  try {
    const redrive = await worker.request('rmq.redrive', { vhost: '/', from: 'dlq', to: 'src', count: 'all', stripXDeath: true }).catch(e => e)
    assert.equal(redrive.code, 'not_permitted')
    const search = await worker.request('rmq.searchFetch', { vhost: '/', queue: 'dlq', count: 10 }).catch(e => e)
    assert.equal(search.code, 'not_permitted')
    assert.equal(broker.calls.filter(c => c.method !== 'GET').length, 0)
    assert.equal(queues.dlq.length, 1)
  } finally { await worker.deactivate(); broker.restore() }
})

test('move messages shares the republish path and preserves properties', async () => {
  const queues = { source: [dead(0), dead(2)], destination: [] as Message[] }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.moveMessages', { vhost: '/', source: 'source', destination: 'destination', destinationVhost: '/other', count: 2 })
    assert.deepEqual(result, { moved: 2, failed: 0, returned: 0, method: 'republish' })
    assert.equal(queues.source.length, 0)
    assert.deepEqual(queues.destination, [dead(0), dead(2)])
    assert.ok(broker.calls.some(c => c.path === '/api/queues/%2Fother/destination'))
    assert.ok(broker.calls.some(c => c.path === '/api/exchanges/%2Fother/amq.default/publish'))
  } finally { await worker.deactivate(); broker.restore() }
})

test('move uses the shovel between virtual hosts when available', async () => {
  const broker = fakeBroker({ queues: { source: [dead(0)], destination: [] }, shovels: true })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.moveMessages', { vhost: '/', source: 'source', destination: 'destination', destinationVhost: '/other', count: 'all' })
    assert.equal(result.method, 'shovel')
    const put = broker.calls.find(c => c.method === 'PUT')
    const value = put?.body?.value as Record<string, unknown>
    assert.equal(value['src-uri'], 'amqp:///%2F')
    assert.equal(value['dest-uri'], 'amqp:///%2Fother')
    assert.equal(value['src-delete-after'], 'queue-length')
  } finally { await worker.deactivate(); broker.restore() }
})

test('replay sends messages sequentially, preserves saved metadata and reports progress', async () => {
  const queues = { orders: [] as Message[], email: [] as Message[] }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main)
  try {
    const messages = Array.from({ length: 51 }, (_, i) => ({
      payload: String(i), payloadEncoding: 'string' as const, ...(i === 2 ? { routingKey: 'email', headers: { source: 'shop' } } : {})
    }))
    assert.deepEqual(await worker.request('rmq.replay', { vhost: '/', exchange: '', routingKey: 'orders', messages, ratePerSecond: 500 }), { sent: 51, routed: 51, unrouted: 0 })
    assert.equal(queues.email[0].payload, '2')
    assert.deepEqual(queues.email[0].properties.headers, { source: 'shop' })
    assert.deepEqual(queues.orders.map(m => m.payload), messages.filter((_, i) => i !== 2).map(m => m.payload))
    assert.ok(worker.posts.some(p => p.event === 'rmq.replay.progress'))
  } finally { await worker.deactivate(); broker.restore() }
})

test('replay stops on the first error and states the partial count', async () => {
  const queues = { orders: [] as Message[] }
  const broker = fakeBroker({ queues, failPublish: (_, n) => n === 2 })
  const worker = await mountWorker(main)
  try {
    const messages = [0, 1, 2].map(i => ({ payload: String(i), payloadEncoding: 'string' as const }))
    const error = await worker.request('rmq.replay', { vhost: '/', exchange: '', routingKey: 'orders', messages }).catch(e => e)
    assert.match(error.message, /Sent 1 of 3, then:/)
    assert.equal(queues.orders.length, 1)
    assert.equal(broker.calls.filter(c => c.path.endsWith('/publish')).length, 2)
  } finally { await worker.deactivate(); broker.restore() }
})

test('readOnly refuses move and replay before a broker mutation', async () => {
  const queues = { source: [dead(0)], destination: [] as Message[] }
  const broker = fakeBroker({ queues })
  const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
  try {
    const move = await worker.request('rmq.moveMessages', { vhost: '/', source: 'source', destination: 'destination', count: 1 }).catch(e => e)
    const replay = await worker.request('rmq.replay', { vhost: '/', exchange: '', routingKey: 'destination', messages: [{ payload: 'hello', payloadEncoding: 'string' }] }).catch(e => e)
    assert.equal(move.code, 'not_permitted')
    assert.equal(replay.code, 'not_permitted')
    assert.equal(queues.source.length, 1)
    assert.equal(queues.destination.length, 0)
    assert.ok(broker.calls.every(c => c.method === 'GET'))
  } finally { await worker.deactivate(); broker.restore() }
})
