import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, emptySnapshot, type Config } from '../model'
import { createTapEngine } from '../tap'
import { createTools, type ToolDeps } from './tools'

function deps(over: { readOnly?: boolean; allowWrites?: boolean } = {}) {
  const mutations: string[] = []
  const taps = createTapEngine()
  const d: ToolDeps = {
    connection: async () => ({ config: { ...DEFAULT_CONFIG }, password: 'guest', readOnly: over.readOnly ?? false }),
    mutate: async <T>(action: string, run: (c: Config, p: string) => Promise<T>) => { mutations.push(action); return run({ ...DEFAULT_CONFIG }, 'guest') },
    snapshot: async () => emptySnapshot(DEFAULT_CONFIG.url),
    allowWrites: async () => over.allowWrites ?? true,
    taps, tapTickMs: 5
  }
  return { d, mutations, taps }
}
const tap = (d: ToolDeps) => createTools(d).find(t => t.name === 'rabbitmq_tap')!

/** Fake broker: queue orders.created bound to shop.events; each get hands out one fictional order. */
async function withBroker<T>(fn: (calls: string[]) => Promise<T>): Promise<T> {
  const original = globalThis.fetch
  const calls: string[] = []
  let n = 0
  globalThis.fetch = async (input, init) => {
    const url = String(input), method = init?.method ?? 'GET'
    calls.push(`${method} ${url.replace('http://localhost:15672', '')}`)
    if (url.endsWith('/api/queues/%2F/orders.created/bindings')) return new Response(JSON.stringify([{ source: '', routing_key: 'orders.created' }, { source: 'shop.events', routing_key: 'order.created', arguments: {} }]))
    if (url.endsWith('/get')) {
      n++
      return new Response(JSON.stringify(n > 3 ? [] : [{ payload: JSON.stringify({ orderId: `ord_${n}`, note: 'y'.repeat(n === 3 ? 6000 : 1) }), payload_encoding: 'string', payload_bytes: n === 3 ? 6026 : 21, redelivered: false, exchange: 'shop.events', routing_key: 'order.created', message_count: 0, properties: { timestamp: 1_764_000_000 } }]))
    }
    return new Response(null, { status: method === 'GET' ? 200 : 201 })
  }
  try { return await fn(calls) } finally { globalThis.fetch = original }
}

test('rabbitmq_tap is refused when readOnly or mcpAllowWrites is off, before any request', async () => {
  await withBroker(async calls => {
    await assert.rejects(() => tap(deps({ readOnly: true }).d).run({ queue: 'orders.created', seconds: 1 }), /readOnly/)
    await assert.rejects(() => tap(deps({ allowWrites: false }).d).run({ queue: 'orders.created', seconds: 1 }), /mcpAllowWrites/)
    assert.deepEqual(calls, [])
  })
  await assert.rejects(() => tap(deps().d).run({ seconds: 1 }), /either exchange or queue/)
  await assert.rejects(() => tap(deps().d).run({ queue: 'q', seconds: 31 }), /seconds must be/)
  await assert.rejects(() => tap(deps().d).run({ queue: 'q', routing_key: 'k' }), /exchange only/)
})

test('rabbitmq_tap collects for the given time, cuts payloads to 4 KiB and deletes the tap queue', async () => {
  await withBroker(async calls => {
    const { d, mutations, taps } = deps()
    const out = await tap(d).run({ queue: 'orders.created', seconds: 1, max_messages: 3 }) as { returned: number; bindingsCopied: number; tapQueue: string; messages: { routingKey: string; payload: string; truncated: boolean; at: string }[] }
    assert.equal(out.bindingsCopied, 1)
    assert.equal(out.returned, 3)
    assert.deepEqual(out.messages.map(m => m.routingKey), ['order.created', 'order.created', 'order.created'])
    assert.equal(JSON.parse(out.messages[0].payload).orderId, 'ord_1')
    assert.equal(out.messages[2].payload.length, 4096)
    assert.equal(out.messages[2].truncated, true)
    assert.equal(out.messages[0].at, '2025-11-24T16:00:00.000Z')
    assert.equal(mutations.length, 1)
    assert.ok(calls.some(c => c === `DELETE /api/queues/%2F/${out.tapQueue}`), 'the tap queue is deleted afterwards')
    assert.ok(calls.some(c => c === `POST /api/bindings/%2F/e/shop.events/q/${out.tapQueue}`))
    assert.equal(taps.size(), 0)
  })
})
