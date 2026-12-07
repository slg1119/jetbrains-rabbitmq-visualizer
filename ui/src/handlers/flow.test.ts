import { assert, mountWorker, test } from 'orca/testing'
import * as main from '../worker'
import { createFlowService } from './flow'
import { DEFAULT_CONFIG } from '../model'

type Call = { method: string; path: string; search: string }
const rate = (r: number) => ({ rate: r })

/** A stubbed Management API: `routes` maps a pathname to a JSON body or a status code to fail with. */
function stubBroker(routes: Record<string, unknown>, delayMs = 0) {
  const original = globalThis.fetch
  const calls: Call[] = []
  let open = 0, maxOpen = 0
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input))
    calls.push({ method: init?.method ?? 'GET', path: url.pathname, search: decodeURIComponent(url.search) })
    open++; maxOpen = Math.max(maxOpen, open)
    try {
      if (delayMs) await new Promise(r => setTimeout(r, delayMs))
      const body = routes[url.pathname]
      if (typeof body === 'number') return new Response(JSON.stringify({ error: 'x', reason: 'denied' }), { status: body, statusText: body === 401 ? 'Unauthorized' : 'Error' })
      return new Response(JSON.stringify(body ?? (url.pathname === '/api/overview' ? {} : [])), { status: 200 })
    } finally { open-- }
  }
  return { calls, get maxOpen() { return maxOpen }, restore: () => { globalThis.fetch = original } }
}

const broker = (mode: 'basic' | 'detailed' | 'none') => {
  const stats = <T>(value: T) => (mode === 'none' ? undefined : value)
  return {
    '/api/overview': { rates_mode: mode, rabbitmq_version: '4.1.0' },
    '/api/queues': [
      { name: 'orders.created', vhost: '/', messages: 12, consumers: 1, arguments: { 'x-dead-letter-exchange': 'orders.dlx' }, message_stats: stats({ publish_details: rate(6), deliver_get_details: rate(5) }) },
      { name: 'orders.created.dlq', vhost: '/', messages: 2, consumers: 0, arguments: {} }
    ],
    '/api/exchanges': [
      { name: 'orders', vhost: '/', type: 'topic', message_stats: stats({ publish_in_details: rate(6), publish_out_details: rate(6) }) },
      { name: 'orders.dlx', vhost: '/', type: 'fanout' }
    ],
    '/api/bindings': [
      { source: 'orders', vhost: '/', destination: 'orders.created', destination_type: 'queue', routing_key: 'order.created' },
      { source: 'orders.dlx', vhost: '/', destination: 'orders.created.dlq', destination_type: 'queue', routing_key: '' }
    ],
    '/api/channels': [{ name: 'app-1 (1)', vhost: '/', connection_details: { name: 'app-1' }, message_stats: stats({ publish_details: rate(6) }) }],
    '/api/connections': [
      { name: 'app-1', user: 'shop', peer_host: '10.0.0.9', client_properties: { connection_name: 'checkout-api' } },
      { name: 'app-2', user: 'shop', peer_host: '10.0.0.8', client_properties: { connection_name: 'fulfillment-worker' } }
    ],
    '/api/consumers': [{ queue: { name: 'orders.created', vhost: '/' }, channel_details: { name: 'app-2 (1)', connection_name: 'app-2' } }],
    '/api/exchanges/%2F/orders': mode === 'detailed'
      ? { name: 'orders', vhost: '/', incoming: [{ channel_details: { name: 'app-1 (1)', connection_name: 'app-1' }, stats: { publish_details: rate(6) } }], outgoing: [{ queue: { name: 'orders.created', vhost: '/' }, stats: { publish_details: rate(5.5) } }] }
      : { name: 'orders', vhost: '/', incoming: [], outgoing: [] }
  }
}
const deps = (vhost = '') => ({ connection: async () => ({ config: { ...DEFAULT_CONFIG, url: 'http://broker.test:15672', vhost }, password: 'pw', readOnly: false }) })

test('detailed mode: exchange detail incoming/outgoing become exact edges; lists are column-filtered GETs', async () => {
  const stub = stubBroker(broker('detailed'))
  try {
    const g = await createFlowService(deps()).tick({ expand: ['g:/|orders'] })
    assert.equal(g.exact, true)
    assert.equal(g.ratesMode, 'detailed')
    assert.deepEqual(g.edges.find(e => e.kind === 'publish'), { from: 'p:checkout-api', to: 'x:/|orders', rate: 6, kind: 'publish' })
    assert.deepEqual(g.edges.find(e => e.kind === 'route'), { from: 'x:/|orders', to: 'q:/|orders.created', rate: 5.5, kind: 'route' })
    assert.equal(g.edges.find(e => e.kind === 'deliver')?.to, 'c:fulfillment-worker')
    assert.ok(g.edges.some(e => e.kind === 'deadletter' && e.from === 'q:/|orders.created' && e.to === 'x:/|orders.dlx'))
    assert.ok(g.edges.some(e => e.kind === 'deadletter' && e.from === 'x:/|orders.dlx' && e.to === 'q:/|orders.created.dlq'))
    assert.equal(g.requests, 8) // overview + 6 lists + 1 detail
    assert.deepEqual(stub.calls.filter(c => c.method !== 'GET'), [])
    const q = stub.calls.find(c => c.path === '/api/queues')!
    assert.match(q.search, /^\?columns=name,vhost,messages,.*message_stats\.publish_details\.rate/)
    assert.ok(stub.calls.find(c => c.path === '/api/consumers')?.search.includes('channel_details.connection_name'))
    // Only the busy exchange gets a detail request.
    assert.deepEqual(stub.calls.filter(c => c.path.startsWith('/api/exchanges/')).map(c => c.path), ['/api/exchanges/%2F/orders'])
  } finally { stub.restore() }
})

test('basic mode: empty details are noticed once and not fetched again; rates_mode is cached', async () => {
  const stub = stubBroker(broker('basic'))
  try {
    const flow = createFlowService(deps())
    const first = await flow.tick({})
    assert.equal(first.exact, false)
    assert.match(first.notice ?? '', /estimated/)
    assert.equal(first.edges.find(e => e.kind === 'route')?.estimated, true)
    const second = await flow.tick({})
    assert.equal(second.requests, 6, 'six lists, no overview (cached), no details')
    assert.equal(stub.calls.filter(c => c.path === '/api/overview').length, 1)
    assert.equal(stub.calls.filter(c => c.path === '/api/exchanges/%2F/orders').length, 1)
  } finally { stub.restore() }
})

test('rates_mode none: no detail requests, bindings with zero rates and a notice', async () => {
  const stub = stubBroker(broker('none'))
  try {
    const g = await createFlowService(deps()).tick({})
    assert.match(g.notice ?? '', /rates_mode = none/)
    assert.ok(g.edges.length > 0 && g.edges.every(e => e.rate === 0))
    assert.equal(stub.calls.some(c => c.path.startsWith('/api/exchanges/')), false)
  } finally { stub.restore() }
})

test('ticks never overlap: identical asks share one flight, others wait their turn', async () => {
  const stub = stubBroker(broker('basic'), 15)
  try {
    const flow = createFlowService(deps())
    const [a, b] = await Promise.all([flow.tick({}), flow.tick({})])
    assert.equal(a, b, 'the second identical ask joined the first')
    assert.equal(stub.calls.filter(c => c.path === '/api/queues').length, 1)
    const order: string[] = []
    await Promise.all([
      flow.tick({ maxNodes: 20 }).then(() => order.push('20')),
      flow.tick({ maxNodes: 30 }).then(() => order.push('30'))
    ])
    assert.deepEqual(order, ['20', '30'])
    assert.equal(stub.calls.filter(c => c.path === '/api/queues').length, 3)
    assert.ok(stub.maxOpen <= 7, `at most one tick's requests at once (saw ${stub.maxOpen})`)
  } finally { stub.restore() }
})

test('vhost scoping, truncation budget and errors', async () => {
  const stub = stubBroker({ ...broker('basic'), '/api/queues/%2F': broker('basic')['/api/queues'] })
  try {
    const flow = createFlowService(deps())
    const g = await flow.tick({ vhost: '/', maxNodes: 8 })
    assert.equal(g.vhost, '/')
    assert.ok(g.nodes.length <= 8)
    for (const path of ['/api/queues/%2F', '/api/exchanges/%2F', '/api/bindings/%2F', '/api/vhosts/%2F/channels', '/api/vhosts/%2F/connections', '/api/consumers/%2F']) {
      assert.ok(stub.calls.some(c => c.path === path), path)
    }
    // The configured vhost applies when none is asked for.
    await createFlowService(deps('staging')).tick(undefined)
    assert.ok(stub.calls.some(c => c.path === '/api/queues/staging'))
    const bad = await flow.tick({ vhost: 4 as never }).catch(e => e)
    assert.equal(bad.code, 'invalid_params')
    const badMax = await flow.tick({ maxNodes: 'x' as never }).catch(e => e)
    assert.equal(badMax.code, 'invalid_params')
  } finally { stub.restore() }
  const denied = stubBroker({ '/api/queues': 401 })
  try {
    const error = await createFlowService(deps()).tick({}).catch(e => e)
    assert.equal(error.code, 'not_permitted')
    assert.match(error.message, /Live flow failed: authentication failed/)
    assert.ok(!/pw/.test(error.message), 'no password in errors')
  } finally { denied.restore() }
})

test('the worker registers rmq.flow and answers with GET requests only', async () => {
  const stub = stubBroker(broker('detailed'))
  const worker = await mountWorker(main)
  try {
    const g = await worker.request('rmq.flow', { maxNodes: 40, groupBy: 'none' })
    assert.equal(g.nodes.some(n => n.id === 'q:/|orders.created'), true)
    assert.deepEqual(stub.calls.filter(c => c.method !== 'GET'), [])
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); stub.restore() }
})
