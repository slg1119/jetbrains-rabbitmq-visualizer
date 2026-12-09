import { assert, test } from 'orca/testing'
import { SQS_CAPABILITIES } from '../broker/provider'
import { rabbitProvider } from '../broker/rabbit'
import type { PeekedMessage } from '../client'
import { DEFAULT_CONFIG, emptySnapshot, type Config } from '../model'
import type { SqsProvider } from '../sqs/provider'
import { createRouter } from './router'
import { createTools, type ToolDeps } from './tools'

const FAKE_SECRET = 'fictional-profile-secret-for-mcp-tests'
const config = { ...DEFAULT_CONFIG }
const sqsQueue = {
  name: 'orders.fifo', vhost: 'us-east-1', messages: 4, messages_ready: 3, messages_unacknowledged: 1, messages_delayed: 2,
  sqs: { url: 'http://sqs.example/123456789012/orders.fifo', arn: 'arn:aws:sqs:us-east-1:123456789012:orders.fifo',
    fifo: true, delaySeconds: 0, visibilityTimeoutSeconds: 30, retentionSeconds: 345600, sourceQueues: ['source.fifo'] }
}
const rawMessage: PeekedMessage = {
  payload: 'é'.repeat(3000), payload_encoding: 'string', payload_bytes: 6000,
  message_count: 3, exchange: '', redelivered: true, routing_key: 'orders.fifo',
  properties: { sqs: { messageId: 'm1', receiveCount: 2 } }
}

function fakeSqs(over: Partial<SqsProvider> = {}) {
  const calls: unknown[][] = []
  const provider: SqsProvider = {
    ...rabbitProvider(config, FAKE_SECRET),
    kind: 'sqs',
    capabilities: SQS_CAPABILITIES,
    fetchRaw: async () => ({ overview: {}, nodes: [], queues: [sqsQueue] }),
    queueDetail: async (...args) => { calls.push(['detail', ...args]); return { queue: args[1], sqs: sqsQueue.sqs } },
    peekGuard: async () => ({ blocked: false }),
    getMessages: async (...args) => { calls.push(['peek', ...args]); return [rawMessage] },
    publish: async input => { calls.push(['publish', input]); return { routed: true } },
    redrive: async input => { calls.push(['redrive', input]); return { method: 'move-task', taskHandle: 'task-1', moved: 0, failed: 0, returned: 0 } },
    redriveTargets: async () => { throw new Error('Unexpected redriveTargets') },
    listMoveTasks: async () => { throw new Error('Unexpected listMoveTasks') },
    startMoveTask: async () => { throw new Error('Unexpected startMoveTask') },
    cancelMoveTask: async () => { throw new Error('Unexpected cancelMoveTask') },
    purgeCooldownMs: () => 0,
    ...over
  }
  return { provider, calls }
}

function deps(over: { readOnly?: boolean; allowWrites?: boolean; provider?: SqsProvider } = {}): ToolDeps & { mutations: string[] } {
  const mutations: string[] = []
  const provider = over.provider ?? rabbitProvider(config, FAKE_SECRET)
  return {
    mutations,
    connection: async () => ({ config, password: FAKE_SECRET, readOnly: over.readOnly ?? false, provider }),
    mutate: async <T>(action: string, run: (c: Config, p: string) => Promise<T>) => {
      mutations.push(action)
      if (over.readOnly) throw new Error(`${action} is disabled: readOnly`)
      return run(config, FAKE_SECRET)
    },
    snapshot: async () => emptySnapshot(DEFAULT_CONFIG.url),
    allowWrites: async () => over.allowWrites ?? true
  }
}

const tool = (d: ToolDeps, name: string) => {
  const found = createTools(d).find(t => t.name === name)
  if (!found) throw new Error(`no tool ${name}`)
  return { ...found, async run(args: Record<string, unknown>) {
    try {
      const answer = await found.run(args)
      assert.ok(!JSON.stringify(answer)?.includes(FAKE_SECRET))
      return answer
    } catch (error) {
      assert.ok(!String(error).includes(FAKE_SECRET))
      throw error
    }
  } }
}

async function withFetch<T>(answer: (url: string, init?: RequestInit) => Response, fn: (calls: { url: string; init?: RequestInit }[]) => Promise<T>): Promise<T> {
  const original = globalThis.fetch
  const calls: { url: string; init?: RequestInit }[] = []
  globalThis.fetch = async (input, init) => { calls.push({ url: String(input), init }); return answer(String(input), init) }
  try { return await fn(calls) } finally { globalThis.fetch = original }
}

test('all legacy and queue tools have schemas and annotations', () => {
  const tools = createTools(deps())
  assert.deepEqual(tools.map(t => t.name), ['rabbitmq_overview', 'rabbitmq_cluster', 'rabbitmq_dlq_summary', 'rabbitmq_list_queues', 'rabbitmq_get_queue', 'rabbitmq_peek_messages', 'rabbitmq_publish', 'rabbitmq_redrive_dlq', 'rabbitmq_tap',
    'queue_overview', 'queue_list', 'queue_get', 'queue_peek', 'queue_publish', 'queue_redrive'])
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

test('queue tools use the RabbitMQ provider and existing redrive', async () => {
  const row = { name: 'orders', vhost: '/', messages: 2, messages_ready: 2, consumers: 0,
    message_stats: { publish_details: { rate: 1.234 } } }
  await withFetch(url => new Response(JSON.stringify(
    url.includes('/api/queues?') ? [row] : url.includes('/bindings') || url.endsWith('/get') || url.includes('/api/nodes') ? [] :
      url.endsWith('/publish') ? { routed: true } : row
  )), async calls => {
    const d = deps()
    const overview = await tool(d, 'queue_overview').run({}) as { broker: string; capabilities: { cluster: boolean } }
    assert.equal(overview.broker, 'rabbitmq')
    assert.equal(overview.capabilities.cluster, true)
    assert.deepEqual(await tool(d, 'queue_list').run({ filter: '^ord', limit: 1, nonEmptyOnly: true }), {
      vhost: '(all)', matched: 1, returned: 1, truncated: false,
      queues: [{ name: 'orders', vhost: '/', messages: 2, ready: 2, unacked: 0, consumers: 0, state: 'unknown',
        publishRate: 1.23, deliverRate: null, isDlq: false }]
    })
    const detail = await tool(d, 'queue_get').run({ queue: 'orders' }) as { name: string; sourceTypes: unknown }
    assert.equal(detail.name, 'orders')
    assert.deepEqual(detail.sourceTypes, {})
    assert.deepEqual(await tool(d, 'queue_peek').run({ queue: 'orders', count: 1 }),
      { vhost: '/', queue: 'orders', returned: 0, queueDepth: 0, messages: [] })
    assert.deepEqual(await tool(d, 'queue_publish').run({ queue: 'orders', payload: '', contentType: 'application/json' }),
      { routed: true, vhost: '/', exchange: '(default)', routing_key: 'orders' })
    const publish = calls.find(c => c.url.endsWith('/publish'))
    assert.equal(JSON.parse(String(publish?.init?.body)).properties.content_type, 'application/json')
    assert.deepEqual(await tool(d, 'queue_redrive').run({ from: 'orders.dlq', to: 'orders', count: 1 }),
      { vhost: '/', from: 'orders.dlq', to: 'orders', method: 'republish', moved: 0, failed: 0, returned: 0 })
  })
})

test('queue tools use the SQS provider and preserve unknown metrics', async () => {
  const { provider, calls } = fakeSqs()
  const d = deps({ provider })
  await withFetch(() => { throw new Error('Unexpected direct broker request') }, async () => {
    const overview = await tool(d, 'queue_overview').run({}) as { broker: string; capabilities: unknown }
    assert.equal(overview.broker, 'sqs')
    assert.deepEqual(overview.capabilities, SQS_CAPABILITIES)
    assert.deepEqual(await tool(d, 'queue_list').run({ filter: 'ORDERS' }), {
      vhost: '(all)', matched: 1, returned: 1, truncated: false,
      queues: [{ name: 'orders.fifo', vhost: 'us-east-1', messages: 4, ready: 3, unacked: 1, consumers: null, state: 'unknown',
        publishRate: null, deliverRate: null, isDlq: true, fifo: true, delayed: 2 }]
    })
    assert.deepEqual(await tool(d, 'queue_get').run({ vhost: 'us-east-1', queue: 'orders.fifo' }), { queue: 'orders.fifo', sqs: sqsQueue.sqs })
    const peek = await tool(d, 'queue_peek').run({ vhost: 'us-east-1', queue: 'orders.fifo', count: 1 }) as { messages: { payload: string; bytes: number; truncated: boolean }[] }
    assert.equal(peek.messages[0].payload, 'é'.repeat(2048))
    assert.equal(peek.messages[0].bytes, 6000)
    assert.equal(peek.messages[0].truncated, true)
    const sqs = { messageGroupId: 'batch', deduplicationId: 'test', delaySeconds: 0 }
    await tool(d, 'queue_publish').run({ vhost: 'us-east-1', queue: 'orders.fifo', payload: 'body', contentType: 'text/plain', headers: { sample: true }, sqs })
    await assert.rejects(tool(d, 'queue_redrive').run({ from: 'orders.fifo', count: 17 }), /always move every message/)
    assert.deepEqual(await tool(d, 'queue_redrive').run({ from: 'orders.fifo', maxPerSecond: 17 }), { method: 'move-task', taskHandle: 'task-1' })
    assert.deepEqual(calls, [
      ['detail', 'us-east-1', 'orders.fifo'],
      ['peek', 'us-east-1', 'orders.fifo', 1, true],
      ['publish', { vhost: 'us-east-1', exchange: '', routingKey: 'orders.fifo', payload: 'body', contentType: 'text/plain',
        headers: { sample: true }, persistent: true, sqs }],
      ['redrive', { from: 'orders.fifo', to: undefined, maxPerSecond: 17 }]
    ])
  })
})

test('SQS peek refuses a guarded queue even if the caller supplies force', async () => {
  const { provider, calls } = fakeSqs({ peekGuard: async () => ({ blocked: true, deadLetterQueue: 'orders-dead', maxReceiveCount: 3 }) })
  await assert.rejects(() => tool(deps({ provider }), 'queue_peek').run({ queue: 'orders', force: true }),
    error => error instanceof Error && 'code' in error && error.code === 'not_permitted'
      && error.message === 'Peeking orders could move messages to orders-dead (maxReceiveCount 3); peek it from the panel if you mean it.')
  assert.deepEqual(calls, [])
})

test('queue writes refuse readOnly and mcpAllowWrites on both brokers before any request', async () => {
  const { provider: sqs, calls: sqsCalls } = fakeSqs()
  await withFetch(() => { throw new Error('Unexpected RabbitMQ request') }, async calls => {
    for (const provider of [undefined, sqs]) {
      for (const [options, message] of [[{ readOnly: true }, /readOnly setting is on/], [{ allowWrites: false }, /mcpAllowWrites.*is off/]] as const) {
        const d = deps({ ...options, provider })
        await assert.rejects(() => tool(d, 'queue_publish').run({ queue: 'q', payload: '' }), message)
        await assert.rejects(() => tool(d, 'queue_redrive').run({ from: 'q' }), message)
        assert.deepEqual(d.mutations, [])
      }
    }
    assert.deepEqual(calls, [])
    assert.deepEqual(sqsCalls, [])
  })
})

test('MCP lists and runs every tool on SQS without exposing profile credentials', async () => {
  const { provider } = fakeSqs()
  const d = deps({ provider })
  d.snapshot = async () => emptySnapshot(`http://sqs.example?token=${FAKE_SECRET}`)
  const tools = createTools(d)
  const route = createRouter({ port: 1234, tools, serverInfo: { name: 'rabbitmq', version: 'test' } })
  const call = async (method: string, params?: unknown) => {
    const response = await route({
      method: 'POST', path: '/mcp', headers: { host: 'localhost:1234' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params })
    })
    assert.ok(!response.body.includes(FAKE_SECRET))
    return JSON.parse(response.body).result
  }
  const list = await call('tools/list')
  assert.deepEqual(list.tools.map((t: { name: string }) => t.name), tools.map(t => t.name))
  const args = { name: 'orders.fifo', queue: 'orders.fifo', from: 'orders.fifo', payload: '' }
  await withFetch(() => { throw new Error('Unexpected direct broker request') }, async calls => {
    const answers = new Map<string, { isError: boolean; content: { text: string }[] }>()
    for (const { name } of tools) {
      const result = await call('tools/call', { name, arguments: args })
      const unsupported = name === 'rabbitmq_cluster' || name === 'rabbitmq_tap'
      assert.equal(result.isError, unsupported)
      if (unsupported) assert.ok(result.content[0].text.endsWith('is not available for SQS profiles; use queue_* tools.'))
      answers.set(name, result)
    }
    assert.deepEqual(answers.get('rabbitmq_list_queues'), answers.get('queue_list'))
    assert.deepEqual(answers.get('rabbitmq_get_queue'), answers.get('queue_get'))
    assert.deepEqual(answers.get('rabbitmq_dlq_summary'), answers.get('queue_peek'))
    assert.deepEqual(calls, [])
  })
})
