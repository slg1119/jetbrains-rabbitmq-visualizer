import { assert, mountWorker, test } from 'orca/testing'
import * as main from '../worker'

type Call = { method: string; path: string; search: string }

/** A stubbed Management API: `routes` maps a pathname to a JSON body or a status code to fail with. */
function stubBroker(routes: Record<string, unknown>) {
  const original = globalThis.fetch
  const calls: Call[] = []
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input))
    calls.push({ method: init?.method ?? 'GET', path: url.pathname, search: url.search })
    const body = routes[url.pathname]
    if (typeof body === 'number') {
      return new Response(JSON.stringify({ error: 'not_authorised', reason: 'Not management user' }), { status: body, statusText: body === 401 ? 'Unauthorized' : 'Forbidden' })
    }
    return new Response(JSON.stringify(body ?? (url.pathname === '/api/overview' ? {} : [])), { status: 200 })
  }
  return { calls, restore: () => { globalThis.fetch = original } }
}

const topologyRoutes = {
  '/api/exchanges': [{ name: '', vhost: '/', type: 'direct' }, { name: 'events', vhost: '/', type: 'topic', internal: false }],
  '/api/exchanges/%2F': [{ name: 'events', vhost: '/', type: 'topic' }],
  '/api/bindings': [{ source: 'events', vhost: '/', destination: 'jobs', destination_type: 'queue', routing_key: 'job.*' }],
  '/api/bindings/%2F': [{ source: 'events', vhost: '/', destination: 'jobs', destination_type: 'queue', routing_key: 'job.*' }],
  '/api/queues': [
    { name: 'jobs', vhost: '/', messages: 4, consumers: 1, arguments: { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'jobs.dlq' } },
    { name: 'jobs.dlq', vhost: '/', messages: 2, consumers: 0, arguments: {} }
  ]
}

test('rmq.topology reads exchanges, bindings and queues with dead-letter arguments, GET only', async () => {
  const broker = stubBroker(topologyRoutes)
  const worker = await mountWorker(main)
  try {
    const t = await worker.request('rmq.topology', {})
    assert.equal(t.vhost, null)
    assert.equal(t.exchanges.length, 2)
    assert.deepEqual(t.bindings, [{ vhost: '/', source: 'events', destination: 'jobs', destinationType: 'queue', routingKey: 'job.*' }])
    assert.deepEqual(t.queues[0], { name: 'jobs', vhost: '/', messages: 4, consumers: 1, dlx: '', dlxRoutingKey: 'jobs.dlq' })
    const queuesCall = broker.calls.find(c => c.path === '/api/queues' && c.search.includes('arguments'))
    assert.equal(decodeURIComponent(queuesCall?.search ?? ''), '?columns=name,vhost,arguments,messages,consumers')
    assert.ok(broker.calls.some(c => c.path === '/api/bindings'))
    const scoped = await worker.request('rmq.topology', { vhost: '/' })
    assert.equal(scoped.vhost, '/')
    assert.ok(broker.calls.some(c => c.path === '/api/bindings/%2F'))
    assert.ok(broker.calls.some(c => c.path === '/api/exchanges/%2F'))
    const bad = await worker.request('rmq.topology', { vhost: 3 as never }).catch(e => e)
    assert.equal(bad.code, 'invalid_params')
    assert.deepEqual(broker.calls.filter(c => c.method !== 'GET'), [])
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('rmq.admin users never returns password hashes, even if the broker sends them', async () => {
  const broker = stubBroker({
    '/api/users': [
      { name: 'guest', tags: ['administrator'], password_hash: 'SECRET-HASH-1', hashing_algorithm: 'rabbit_password_hashing_sha256', limits: {} },
      { name: 'app', tags: 'monitoring,management', password_hash: 'SECRET-HASH-2' }
    ]
  })
  const worker = await mountWorker(main)
  try {
    const r = await worker.request('rmq.admin', { section: 'users' })
    assert.deepEqual(r, { section: 'users', rows: [{ name: 'app', tags: 'monitoring,management' }, { name: 'guest', tags: 'administrator' }] })
    assert.equal(JSON.stringify(r).includes('SECRET-HASH'), false)
    assert.equal(JSON.stringify(r).includes('password'), false)
    const call = broker.calls.find(c => c.path === '/api/users')
    assert.equal(decodeURIComponent(call?.search ?? ''), '?columns=name,tags')
  } finally { await worker.deactivate(); broker.restore() }
})

test('rmq.admin answers denied on 401 and 403 instead of failing', async () => {
  const broker = stubBroker({ '/api/policies': 401, '/api/permissions': 403 })
  const worker = await mountWorker(main)
  try {
    const policies = await worker.request('rmq.admin', { section: 'policies' })
    assert.equal(policies.section, 'policies')
    assert.deepEqual(policies.rows, [])
    assert.match(policies.denied ?? '', /401/)
    const permissions = await worker.request('rmq.admin', { section: 'permissions' })
    assert.match(permissions.denied ?? '', /403/)
    const bad = await worker.request('rmq.admin', { section: 'delete-everything' as never }).catch(e => e)
    assert.equal(bad.code, 'invalid_params')
    assert.deepEqual(broker.calls.filter(c => c.method !== 'GET'), [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('rmq.admin sections normalize vhosts, permissions, policies, feature flags and node info', async () => {
  const broker = stubBroker({
    '/api/vhosts': [{ name: '/', messages: 7, messages_ready: 5, messages_unacknowledged: 2, tracing: false, metadata: { default_queue_type: 'quorum' } }],
    '/api/permissions': [{ user: 'guest', vhost: '/', configure: '.*', write: '.*', read: '^amq' }],
    '/api/policies': [{ name: 'ttl', vhost: '/', pattern: '^tmp\\.', 'apply-to': 'queues', priority: 1, definition: { 'message-ttl': 60000 } }],
    '/api/feature-flags': [{ name: 'quorum_queue', state: 'enabled', stability: 'required', desc: 'Quorum queues' }],
    '/api/overview': { cluster_name: 'rabbit@local', node: 'rabbit@local', rabbitmq_version: '4.2.9', erlang_version: '27.3', management_version: '4.2.9' },
    '/api/nodes': [{
      name: 'rabbit@local', running: true, uptime: 90_061_000, enabled_plugins: ['rabbitmq_prometheus', 'rabbitmq_management'],
      applications: [{ name: 'rabbitmq_management', version: '4.2.9' }, { name: 'rabbitmq_prometheus', version: '4.2.9' }]
    }]
  })
  const worker = await mountWorker(main)
  try {
    const vhosts = await worker.request('rmq.admin', { section: 'vhosts' })
    assert.deepEqual(vhosts.rows, [{ name: '/', messages: 7, ready: 5, unacked: 2, tracing: false, defaultQueueType: 'quorum' }])
    const perms = await worker.request('rmq.admin', { section: 'permissions' })
    assert.deepEqual(perms.rows, [{ user: 'guest', vhost: '/', configure: '.*', write: '.*', read: '^amq' }])
    const policies = await worker.request('rmq.admin', { section: 'policies' })
    assert.deepEqual(policies.rows, [{ name: 'ttl', vhost: '/', pattern: '^tmp\\.', applyTo: 'queues', priority: 1, definition: '{"message-ttl":60000}' }])
    const flags = await worker.request('rmq.admin', { section: 'featureFlags' })
    assert.deepEqual(flags.rows, [{ name: 'quorum_queue', state: 'enabled', stability: 'required', description: 'Quorum queues' }])
    const node = await worker.request('rmq.admin', { section: 'node' })
    assert.deepEqual(node.rows, [{ name: 'rabbitmq_management', version: '4.2.9' }, { name: 'rabbitmq_prometheus', version: '4.2.9' }])
    const info = Object.fromEntries((node.info ?? []).map(i => [i.label, i.value]))
    assert.equal(info.RabbitMQ, '4.2.9')
    assert.equal(info.Erlang, '27.3')
    assert.equal(info.Uptime, '1d 1h 1m')
    assert.equal(info.Running, 'yes')
    assert.deepEqual(broker.calls.filter(c => c.method !== 'GET'), [])
  } finally { await worker.deactivate(); broker.restore() }
})
