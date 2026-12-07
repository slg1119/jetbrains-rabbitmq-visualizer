import { assert, mockHost, mountWorker, test } from 'orca/testing'
import * as main from '../worker'

/** An assert.rejects matcher: the error's code and, optionally, its message. */
const hasCode = (code: string, message?: RegExp) => (e: unknown) => (e as { code?: string }).code === code && (!message || message.test((e as Error).message))

type Call = { method: string; url: string; body?: unknown }

/** A fake Management API: one topic exchange, tap queues that hold two orders.created messages. */
async function withBroker<T>(fn: (calls: Call[]) => Promise<T>): Promise<T> {
  const original = globalThis.fetch
  const calls: Call[] = []
  const tapQueues = new Set<string>()
  globalThis.fetch = async (input, init) => {
    const url = String(input), method = init?.method ?? 'GET'
    const body = init?.body ? JSON.parse(String(init.body)) : undefined
    calls.push({ method, url, body })
    const tap = /\/api\/queues\/%2F\/(orca\.tap\.[0-9a-f]+)(\/get)?$/.exec(url.split('?')[0])
    if (tap && method === 'PUT') { tapQueues.add(tap[1]); return new Response(null, { status: 201 }) }
    if (tap && method === 'DELETE') return tapQueues.delete(tap[1]) ? new Response(null, { status: 204 }) : new Response('{"reason":"Not Found"}', { status: 404 })
    if (tap && tap[2]) {
      if (!tapQueues.has(tap[1])) return new Response('{"reason":"Not Found"}', { status: 404 })
      return new Response(JSON.stringify([1, 2].map(i => ({
        payload: JSON.stringify({ orderId: `ord_${i}` }), payload_encoding: 'string', payload_bytes: 18, redelivered: false,
        exchange: 'shop.events', routing_key: 'order.created', message_count: 2 - i, properties: { content_type: 'application/json' }
      }))))
    }
    if (url.includes('/api/bindings/')) return new Response(null, { status: 201 })
    if (url.endsWith('/api/exchanges/%2F/shop.events')) return new Response(JSON.stringify({ name: 'shop.events', type: 'topic' }))
    return new Response(JSON.stringify(url.includes('/api/overview') ? {} : []))
  }
  try { return await fn(calls) } finally { globalThis.fetch = original }
}

const tapCalls = (calls: Call[]) => calls.filter(c => c.url.includes('orca.tap.') || c.url.includes('/api/bindings/'))

test('rmq.tap.start is refused with not_permitted in readOnly, before any broker write', async () => {
  await withBroker(async calls => {
    const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
    try {
      await assert.rejects(() => worker.request('rmq.tap.start', { vhost: '/', exchange: 'shop.events' }), hasCode('not_permitted', /readOnly/))
      assert.deepEqual(tapCalls(calls), [])
      await assert.rejects(() => worker.request('rmq.tap.start', { vhost: '/' } as never), hasCode('invalid_params'))
    } finally { await worker.deactivate() }
  })
})

test('start, poll, list and stop go through the worker; deactivate deletes running taps', async () => {
  await withBroker(async calls => {
    const worker = await mountWorker(main)
    try {
      const started = await worker.request('rmq.tap.start', { vhost: '/', exchange: 'shop.events', routingKey: 'order.*' })
      assert.match(started.queue, /^orca\.tap\.[0-9a-f]{8}$/)
      assert.equal(started.bindings, 1)
      const declare = calls.find(c => c.method === 'PUT' && c.url.includes(started.queue))!
      assert.deepEqual(declare.body, { durable: false, auto_delete: false, arguments: { 'x-expires': 60000, 'x-max-length': 1000, 'x-overflow': 'drop-head', 'x-queue-type': 'classic', 'x-orca-tap': true } })
      const bind = calls.find(c => c.url.includes('/api/bindings/'))!
      assert.ok(bind.url.endsWith(`/api/bindings/%2F/e/shop.events/q/${started.queue}`))
      assert.deepEqual(bind.body, { routing_key: 'order.*', arguments: {} })

      const polled = await worker.request('rmq.tap.poll', { tapId: started.tapId, max: 10 })
      assert.equal(polled.active, true)
      assert.deepEqual(polled.messages.map(m => [m.seq, m.routingKey, JSON.parse(m.payload).orderId]), [[1, 'order.created', 'ord_1'], [2, 'order.created', 'ord_2']])
      const get = calls.find(c => c.url.endsWith(`${started.queue}/get`))!
      assert.equal((get.body as { ackmode: string }).ackmode, 'ack_requeue_false')
      assert.equal((get.body as { count: number }).count, 10)

      const listed = await worker.request('rmq.tap.list')
      assert.deepEqual(listed.taps.map(t => [t.exchange, t.queue, t.routingKey]), [['shop.events', started.queue, 'order.*']])
      assert.deepEqual(await worker.request('rmq.tap.stop', { tapId: started.tapId }), { ok: true })
      assert.ok(calls.some(c => c.method === 'DELETE' && c.url.endsWith(started.queue)))
      await assert.rejects(() => worker.request('rmq.tap.poll', { tapId: started.tapId }), /not running/)

      const second = await worker.request('rmq.tap.start', { vhost: '/', exchange: 'shop.events' })
      await worker.deactivate()
      await new Promise(r => setTimeout(r, 10))
      assert.ok(calls.some(c => c.method === 'DELETE' && c.url.endsWith(second.queue)), 'deactivate deletes the tap queue')
      assert.deepEqual(worker.refusals, [])
    } finally { await worker.deactivate() }
  })
})
