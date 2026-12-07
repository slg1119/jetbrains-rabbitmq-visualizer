import { assert, mountWorker, test } from 'orca/testing'
import * as main from '../worker'
import '../protocol-cluster'

type Call = { path: string; method: string; body?: Record<string, unknown> }
async function withBroker(fn: (calls: Call[]) => Promise<void>) {
  const original = globalThis.fetch
  const calls: Call[] = []
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input))
    calls.push({ path: url.pathname + url.search, method: init?.method ?? 'GET',
      body: typeof init?.body === 'string' ? JSON.parse(init.body) : undefined })
    const data = url.pathname.endsWith('/get')
      ? [{ properties: { headers: { 'x-death': [{ queue: 'orders.created', reason: 'rejected', exchange: 'orders', count: 3 }] } } }]
      : url.pathname === '/api/nodes' ? [{ name: 'rabbit@shop', running: true, fd_used: 5 }]
      : url.pathname === '/api/queues' ? [{ name: 'orders.created', vhost: '/', type: 'quorum', leader: 'rabbit@shop', members: ['rabbit@shop'], online: ['rabbit@shop'] }]
      : {}
    return new Response(JSON.stringify(data))
  }
  try { await fn(calls) } finally { globalThis.fetch = original }
}

test('cluster worker request reads cluster-wide node and queue details', async () => {
  await withBroker(async calls => {
    const worker = await mountWorker(main)
    try {
      const view = await worker.request('rmq.cluster')
      assert.equal(view.nodes[0].fdUsed, 5)
      assert.equal(view.nodes[0].leaders, 1)
      assert.equal(view.quorum.total, 1)
      assert.ok(calls.some(c => c.path === '/api/nodes' && c.method === 'GET'))
      assert.ok(calls.some(c => c.path === '/api/queues?columns=name,vhost,type,node,leader,members,online' && c.method === 'GET'))
    } finally { await worker.deactivate() }
  })
})

test('DLQ summary worker request defaults to 50 and caps at 200 using requeue mode', async () => {
  await withBroker(async calls => {
    const worker = await mountWorker(main)
    try {
      const input = { vhost: '/', queue: 'orders.dlq' }
      const summary = await worker.request('rmq.dlqSummary', input)
      assert.equal(summary.total, 3)
      assert.deepEqual(summary.reasons, [{ reason: 'rejected', count: 3 }])
      await worker.request('rmq.dlqSummary', { ...input, count: 250 })
      const gets = calls.filter(c => c.path === '/api/queues/%2F/orders.dlq/get')
      assert.deepEqual(gets.map(c => c.body?.count), [50, 200])
      assert.ok(gets.every(c => c.method === 'POST' && c.body?.ackmode === 'ack_requeue_true'))
    } finally { await worker.deactivate() }
  })
})
