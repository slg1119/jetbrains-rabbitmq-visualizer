import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, emptySnapshot, type Config } from '../model'
import { createTools, type ToolDeps } from './tools'

function deps(over: { readOnly?: boolean; allowWrites?: boolean } = {}): ToolDeps & { mutations: string[] } {
  const mutations: string[] = []
  return {
    mutations,
    connection: async () => ({ config: { ...DEFAULT_CONFIG }, password: 'guest', readOnly: over.readOnly ?? false }),
    mutate: async <T>(action: string, run: (c: Config, p: string) => Promise<T>) => {
      mutations.push(action)
      if (over.readOnly) throw new Error(`${action} is disabled: readOnly`)
      return run({ ...DEFAULT_CONFIG }, 'guest')
    },
    snapshot: async () => emptySnapshot(DEFAULT_CONFIG.url),
    allowWrites: async () => over.allowWrites ?? true
  }
}

const tool = (d: ToolDeps, name: string) => {
  const found = createTools(d).find(t => t.name === name)
  if (!found) throw new Error(`no tool ${name}`)
  return found
}

async function withFetch<T>(answer: (url: string, init?: RequestInit) => Response, fn: (calls: { url: string; init?: RequestInit }[]) => Promise<T>): Promise<T> {
  const original = globalThis.fetch
  const calls: { url: string; init?: RequestInit }[] = []
  globalThis.fetch = async (input, init) => { calls.push({ url: String(input), init }); return answer(String(input), init) }
  try { return await fn(calls) } finally { globalThis.fetch = original }
}

test('nine tools with schemas and annotations', () => {
  const tools = createTools(deps())
  assert.deepEqual(tools.map(t => t.name), ['rabbitmq_overview', 'rabbitmq_cluster', 'rabbitmq_dlq_summary', 'rabbitmq_list_queues', 'rabbitmq_get_queue', 'rabbitmq_peek_messages', 'rabbitmq_publish', 'rabbitmq_redrive_dlq', 'rabbitmq_tap'])
  for (const t of tools) assert.equal(t.inputSchema.type, 'object')
  assert.equal(tools[0].annotations?.readOnlyHint, true)
  assert.equal(tools[6].annotations?.readOnlyHint, false)
  assert.equal(tools[7].annotations?.destructiveHint, true)
})

test('list_queues filters, sorts, limits and drops empty queues', async () => {
  const queues = [
    { name: 'jobs', vhost: '/', messages: 5, consumers: 1 },
    { name: 'jobs.dlq', vhost: '/', messages: 9, consumers: 0 },
    { name: 'idle', vhost: '/', messages: 0 },
    { name: 'jobs-2', vhost: '/', messages: 1 }
  ]
  await withFetch(() => new Response(JSON.stringify(queues)), async calls => {
    const out = await tool(deps(), 'rabbitmq_list_queues').run({ filter: '^jobs', nonEmptyOnly: true, limit: 2 }) as { matched: number; truncated: boolean; queues: { name: string; isDlq?: boolean }[] }
    assert.equal(out.matched, 3)
    assert.equal(out.truncated, true)
    assert.deepEqual(out.queues.map(q => q.name), ['jobs.dlq', 'jobs'])
    assert.equal(out.queues[0].isDlq, true)
    assert.ok(calls[0].url.startsWith('http://localhost:15672/api/queues?columns='))
  })
  await assert.rejects(() => tool(deps(), 'rabbitmq_list_queues').run({ filter: '(' }), /not a valid regular expression/)
  await assert.rejects(() => tool(deps(), 'rabbitmq_list_queues').run({ limit: 501 }), /limit must be/)
})

test('publish is refused when readOnly or mcpAllowWrites is off, before any request', async () => {
  await withFetch(() => new Response('{"routed":true}'), async calls => {
    const d1 = deps({ readOnly: true })
    await assert.rejects(() => tool(d1, 'rabbitmq_publish').run({ queue: 'q', payload: 'x' }), /readOnly/)
    const d2 = deps({ allowWrites: false })
    await assert.rejects(() => tool(d2, 'rabbitmq_publish').run({ queue: 'q', payload: 'x' }), /mcpAllowWrites/)
    await assert.rejects(() => tool(d2, 'rabbitmq_redrive_dlq').run({ from: 'q.dlq', to: 'q' }), /mcpAllowWrites/)
    assert.equal(calls.length, 0)
    assert.deepEqual([...d1.mutations, ...d2.mutations], [])
  })
})

test('publish to a queue goes through the default exchange via mutate', async () => {
  await withFetch(() => new Response('{"routed":true}'), async calls => {
    const d = deps()
    const out = await tool(d, 'rabbitmq_publish').run({ queue: 'orca-mcp-smoke', payload: '{"a":1}', content_type: 'application/json', headers: { n: 1 }, properties: { message_id: 'm1' } })
    assert.deepEqual(out, { routed: true, vhost: '/', exchange: '(default)', routing_key: 'orca-mcp-smoke' })
    assert.deepEqual(d.mutations, ['Publish'])
    assert.ok(calls[0].url.endsWith('/api/exchanges/%2F/amq.default/publish'))
    const body = JSON.parse(String(calls[0].init?.body))
    assert.equal(body.routing_key, 'orca-mcp-smoke')
    assert.deepEqual(body.properties, { message_id: 'm1', delivery_mode: 2, content_type: 'application/json', headers: { n: 1 } })
  })
  await assert.rejects(() => tool(deps(), 'rabbitmq_publish').run({ queue: 'q', exchange: 'x', payload: '' }), /not both/)
  await assert.rejects(() => tool(deps(), 'rabbitmq_publish').run({ payload: '' }), /Give a queue/)
  await assert.rejects(() => tool(deps(), 'rabbitmq_publish').run({ queue: 'q', payload: '', properties: { user_id: 'x' } }), /Unknown property/)
})

test('peek requeues, truncates to 4 KiB and goes through mutate', async () => {
  const big = 'x'.repeat(5000)
  await withFetch(() => new Response(JSON.stringify([{ payload: big, payload_encoding: 'string', payload_bytes: 9000, redelivered: false, exchange: '', routing_key: 'q', message_count: 3, properties: {} }])), async calls => {
    const d = deps()
    const out = await tool(d, 'rabbitmq_peek_messages').run({ queue: 'q', count: 1 }) as { queueDepth: number; messages: { payload: string; truncated: boolean; bytes: number }[] }
    assert.equal(out.messages[0].payload.length, 4096)
    assert.equal(out.messages[0].truncated, true)
    assert.equal(out.messages[0].bytes, 9000)
    assert.equal(out.queueDepth, 4)
    assert.equal(d.mutations.length, 1)
    const body = JSON.parse(String(calls[0].init?.body))
    assert.equal(body.ackmode, 'ack_requeue_true')
    assert.equal(body.truncate, 4096)
  })
  await assert.rejects(() => tool(deps(), 'rabbitmq_peek_messages').run({ queue: 'q', count: 51 }), /count must be/)
})

test('a 404 from the Management API reads as not found', async () => {
  await withFetch(() => new Response('{"error":"Object Not Found","reason":"Not Found"}', { status: 404, statusText: 'Not Found' }), async () => {
    await assert.rejects(() => tool(deps(), 'rabbitmq_get_queue').run({ name: 'gone' }), /^Error: Not found \(check the queue name and vhost\)/)
  })
})

test('cluster tool returns warnings first and uses only GET requests', async () => {
  await withFetch(url => new Response(JSON.stringify(url.endsWith('/api/nodes')
    ? [{ name: 'rabbit@shop', running: false }] : [])), async calls => {
    const d = deps({ readOnly: true, allowWrites: false })
    const out = await tool(d, 'rabbitmq_cluster').run({}) as { warnings: string[] }
    assert.deepEqual(out.warnings, ['rabbit@shop is not running'])
    assert.equal(Object.keys(out)[0], 'warnings')
    assert.equal(calls.length, 2)
    assert.ok(calls.every(c => c.init?.method === 'GET'))
    assert.deepEqual(d.mutations, [])
  })
})

test('DLQ summary tool requeues with guarded peek and returns only death statistics', async () => {
  await withFetch(() => new Response(JSON.stringify([{ payload: 'not returned', properties: {
    headers: { 'x-death': [{ queue: 'email.send', exchange: 'email', reason: 'expired', count: 2, 'routing-keys': ['send'] }] }
  } }])), async calls => {
    const d = deps({ allowWrites: false })
    const out = await tool(d, 'rabbitmq_dlq_summary').run({ queue: 'email.dlq', vhost: '/shop' }) as { total: number; reasons: unknown[] }
    assert.equal(out.total, 2)
    assert.deepEqual(out.reasons, [{ reason: 'expired', count: 2 }])
    assert.ok(!JSON.stringify(out).includes('not returned'))
    assert.ok(calls[0].url.endsWith('/api/queues/%2Fshop/email.dlq/get'))
    const body = JSON.parse(String(calls[0].init?.body))
    assert.equal(body.count, 50)
    assert.equal(body.ackmode, 'ack_requeue_true')
    await assert.rejects(() => tool(deps({ readOnly: true }), 'rabbitmq_dlq_summary').run({ queue: 'email.dlq' }), /readOnly/)
    assert.equal(calls.length, 1)
  })
})
