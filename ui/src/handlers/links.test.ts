import { assert, mockHost, mountWorker, test, type TestWorker } from 'orca/testing'
import * as main from '../worker'
import { SQS_CAPABILITIES, type BrokerProvider } from '../broker/provider'
import '../protocol-links'

async function withBroker(routes: Record<string, unknown>, run: (worker: TestWorker, calls: string[]) => Promise<void>, vhost = '') {
  const original = globalThis.fetch
  const calls: string[] = []
  globalThis.fetch = async (input, init) => {
    const { pathname, search } = new URL(String(input))
    if (/^\/api\/(shovels|federation-links)/.test(pathname)) calls.push(`${init?.method} ${pathname}${search}`)
    const data = routes[pathname] ?? []
    if (typeof data === 'number') return new Response(JSON.stringify({ reason: 'Denied amqps://example:private@host.test/' }), {
      status: data, statusText: data === 400 ? 'Bad Request' : data === 403 ? 'Forbidden' : 'Not Found'
    })
    return new Response(JSON.stringify(data))
  }
  try {
    const host = mockHost({ settings: { readOnly: true, vhost, url: 'https://broker.test' } })
    const worker = await mountWorker(main, { host })
    try { await run(worker, calls) } finally { await worker.deactivate() }
  } finally { globalThis.fetch = original }
}

test('rmq.links reads static and dynamic shovels in read-only mode and only returns URI hosts', async () => {
  const timestamp = '2026-12-11 9:04:00'
  await withBroker({
    '/api/shovels': [
      { name: 'archive', type: 'static', node: 'rabbit@a', state: 'running', timestamp,
        src_queue: 'orders.created', src_uri: 'amqp://example:p%40ss@east.test:5672/v?token=private',
        dest_exchange: 'history', dest_exchange_key: 'orders.#', dest_uri: 'amqps://example:private@west.test/v' },
      { name: 'billing', vhost: '/', type: 'dynamic', state: 'starting', src_exchange: 'orders', src_exchange_key: 'paid',
        src_uri: ['amqps://example:private@north.test/', 'amqp://example:private@'], dest_queue: 'payments.capture' },
      { name: 'retry', vhost: '/', type: 'dynamic', state: 'terminated', reason: 'Timeout on amqps://example:private@east.test',
        dest_uri: 'amqp://example:private@', password: 'private' },
      { name: 'copy', type: 'static', state: 'terminated', error: 'Connection refused password=private' }
    ]
  }, async (worker, calls) => {
    const result = await worker.request('rmq.links', {})
    assert.deepEqual(calls, ['GET /api/shovels', 'GET /api/federation-links'])
    assert.ok(!/private|example|p%40ss|amqps?:|token=/.test(JSON.stringify(result)))
    assert.ok(result.shovels.available)
    const [archive, billing, retry, copy] = result.shovels.rows
    assert.deepEqual([archive.name, archive.vhost, archive.type, archive.state, archive.node, archive.timestamp],
      ['archive', '', 'static', 'running', 'rabbit@a', timestamp])
    assert.equal(archive.source, 'queue orders.created @ east.test')
    assert.equal(archive.destination, 'exchange history (orders.#) @ west.test')
    assert.equal(billing.type, 'dynamic')
    assert.equal(billing.vhost, '/')
    assert.equal(billing.source, 'exchange orders (paid) @ north.test')
    assert.equal(billing.destination, 'queue payments.capture')
    assert.equal(retry.reason, 'Timeout on [redacted]')
    assert.equal(retry.destination, undefined)
    assert.equal(copy.reason, 'Connection refused [redacted]')
    assert.deepEqual(result.federation, { available: true, rows: [] })
  })
})

test('rmq.links maps local exchange and queue targets, isolates 404s and honors vhost scope', async () => {
  await withBroker({
    '/api/shovels/%2F': 404,
    '/api/federation-links/%2F': [
      { upstream: 'east', vhost: '/', type: 'exchange', exchange: 'orders', upstream_exchange: 'remote', status: 'running',
        uri: 'amqps://example:private@east.test:5671/v?token=private', node: 'rabbit@a', timestamp: '2026-12-11 13:00:00' },
      { upstream: 'west', vhost: '/', type: 'queue', queue: 'jobs', upstream_queue: 'incoming', status: 'error',
        uri: 'amqp://example:private@', error: 'Cannot reach amqp://example:private@west.test' }
    ],
    '/api/federation-links/shop%2Ftest': 404
  }, async (worker, calls) => {
    const { shovels, federation } = await worker.request('rmq.links', {})
    assert.deepEqual(shovels, { available: false, rows: [] })
    assert.ok(federation.available)
    assert.ok(!/private|example|amqps?:/.test(JSON.stringify(federation)))
    const [east, west] = federation.rows
    assert.deepEqual([east.upstream, east.vhost, east.type, east.target, east.status, east.uri, east.node, east.timestamp],
      ['east', '/', 'exchange', 'orders', 'running', 'east.test', 'rabbit@a', '2026-12-11 13:00:00'])
    assert.deepEqual([west.type, west.target, west.status, west.uri, west.error], ['queue', 'jobs', 'error', undefined, 'Cannot reach [redacted]'])
    const scoped = await worker.request('rmq.links', { vhost: 'shop/test' })
    assert.deepEqual(scoped, { shovels: { available: true, rows: [] }, federation: { available: false, rows: [] } })
    assert.deepEqual(calls, [
      'GET /api/shovels/%2F', 'GET /api/federation-links/%2F',
      'GET /api/shovels/shop%2Ftest', 'GET /api/federation-links/shop%2Ftest'
    ])
  }, '/')
})

test('rmq.links rejects invalid vhosts and propagates non-404 failures without URI credentials', async () => {
  await withBroker({ '/api/shovels': 400, '/api/federation-links/%2F': 403 }, async (worker, calls) => {
    await assert.rejects(worker.request('rmq.links', { vhost: 42 as never }), /vhost must be a string/)
    assert.deepEqual(calls, [])
    await assert.rejects(worker.request('rmq.links', {}), /400 Bad Request: Denied \[redacted\]$/)
    await assert.rejects(worker.request('rmq.links', { vhost: '/' }), /403 Forbidden: Denied \[redacted\]$/)
  })
})

test('rmq.links is unavailable for SQS profiles', async () => {
  const unexpected = async () => { throw new Error('Unexpected provider call') }
  const provider: BrokerProvider = {
    kind: 'sqs', capabilities: SQS_CAPABILITIES, fetchRaw: async () => ({ overview: {}, queues: [], nodes: [] }),
    queueDetail: unexpected, publish: unexpected, getMessages: unexpected,
    purgeQueue: unexpected, deleteQueue: unexpected, declareQueue: unexpected
  }
  const host = mockHost({ settings: { url: 'https://broker.test' } })
  const worker = await mountWorker({ ...main, default: orca => main.default(orca, () => provider) }, { host })
  try {
    await assert.rejects(worker.request('rmq.links', {}), /not available for SQS profiles/)
  } finally { await worker.deactivate() }
})
