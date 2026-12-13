import { assert, mockHost, mountWorker, test } from 'orca/testing'
import * as main from '../worker'
import { SQS_CAPABILITIES } from '../broker/provider'
import type { PutPolicyRequest } from '../protocol-admin'

type Call = { method: string; path: string; search: string; body?: unknown }

/** A stubbed Management API: `routes` maps a pathname to a JSON body or a status code to fail with. */
function stubBroker(routes: Record<string, unknown>) {
  const original = globalThis.fetch
  const calls: Call[] = []
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input))
    calls.push({ method: init?.method ?? 'GET', path: url.pathname, search: url.search,
      body: init?.body ? JSON.parse(String(init.body)) : undefined })
    const body = routes[url.pathname]
    if (body === 204) return new Response(null, { status: 204 })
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

const target = { vhost: '/', name: 'orders/ttl #1' }
const policy: PutPolicyRequest = {
  ...target, pattern: '^orders\\.', applyTo: 'queues', priority: 3,
  definition: { 'message-ttl': 60000, 'dead-letter-exchange': '', 'ha-params': ['a', 'b'], 'queue-version-flag': true }
}
const policyPath = '/api/policies/%2F/orders%2Fttl%20%231'

test('policy writes encode both path segments, PUT the whole definition and return empty results', async () => {
  const broker = stubBroker({ [policyPath]: 204 })
  const worker = await mountWorker(main)
  try {
    assert.deepEqual(await worker.request('rmq.putPolicy', policy), {})
    assert.deepEqual(await worker.request('rmq.deletePolicy', target), {})
    assert.deepEqual(broker.calls.filter(c => c.method !== 'GET'), [
      { method: 'PUT', path: policyPath, search: '', body: {
        pattern: '^orders\\.', 'apply-to': 'queues', priority: 3, definition: policy.definition
      } },
      { method: 'DELETE', path: policyPath, search: '', body: undefined }
    ])
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('policies return complete editable definitions beyond the display limit', async () => {
  const definition = { 'ha-params': Array.from({ length: 80 }, (_, i) => 'node-' + i), 'message-ttl': 0 }
  const broker = stubBroker({ '/api/policies': [{ ...target, definition }] })
  const worker = await mountWorker(main)
  try {
    const result = await worker.request('rmq.admin', { section: 'policies' })
    assert.deepEqual(JSON.parse(String(result.rows[0].definition)), definition)
  } finally { await worker.deactivate(); broker.restore() }
})

test('policy writes reject invalid targets, patterns, scope, priority and definition before HTTP', async () => {
  const broker = stubBroker({})
  const worker = await mountWorker(main)
  try {
    for (const patch of [
      { vhost: '' }, { name: '  ' }, { name: 1 }, { pattern: '' }, { pattern: '[' }, { pattern: false },
      { applyTo: 'streams' }, { priority: 0.5 }, { priority: '1' }, { definition: {} }, { definition: null },
      { definition: ['x'] }, { definition: { x: {} } }, { definition: { x: [1] } }, { definition: { x: null } }
    ]) {
      const error = await worker.request('rmq.putPolicy', { ...policy, ...patch } as never).catch(e => e)
      assert.equal(error.code, 'invalid_params', JSON.stringify(patch))
    }
    for (const patch of [{ vhost: '' }, { vhost: 1 }, { name: ' ' }, { name: '..' }]) {
      const error = await worker.request('rmq.deletePolicy', { ...target, ...patch } as never).catch(e => e)
      assert.equal(error.code, 'invalid_params')
    }
    assert.deepEqual(broker.calls.filter(c => c.method !== 'GET'), [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('read-only mode refuses both policy writes before HTTP', async () => {
  const broker = stubBroker({})
  const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
  try {
    for (const error of [await worker.request('rmq.putPolicy', policy).catch(e => e),
      await worker.request('rmq.deletePolicy', target).catch(e => e)]) {
      assert.equal(error.code, 'not_permitted')
      assert.match(error.message, /readOnly/)
    }
    assert.deepEqual(broker.calls.filter(c => c.method !== 'GET'), [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('SQS refuses policy requests without making Management API calls', async () => {
  const broker = stubBroker({})
  const unexpected = async () => { throw new Error('Unexpected SQS operation') }
  const worker = await mountWorker({ ...main, default: orca => main.default(orca, () => ({
    kind: 'sqs', capabilities: SQS_CAPABILITIES, fetchRaw: async () => ({ overview: {}, nodes: [], queues: [] }),
    queueDetail: unexpected, publish: unexpected, getMessages: unexpected, purgeQueue: unexpected,
    deleteQueue: unexpected, declareQueue: unexpected
  })) })
  try {
    for (const error of [await worker.request('rmq.putPolicy', policy).catch(e => e),
      await worker.request('rmq.deletePolicy', target).catch(e => e)]) {
      assert.equal(error.code, 'invalid_params')
      assert.match(error.message, /not available for SQS/)
    }
    assert.deepEqual(broker.calls, [])
  } finally { await worker.deactivate(); broker.restore() }
})

test('policy writes map 401 and 403 to the required RabbitMQ tags', async () => {
  const broker = stubBroker({ [policyPath]: 401, '/api/policies/%2F/other': 403 })
  const worker = await mountWorker(main)
  try {
    const save = await worker.request('rmq.putPolicy', policy).catch(e => e)
    const remove = await worker.request('rmq.deletePolicy', { vhost: '/', name: 'other' }).catch(e => e)
    for (const error of [save, remove]) {
      assert.equal(error.code, 'not_permitted')
      assert.match(error.message, /policymaker or administrator tag/)
    }
  } finally { await worker.deactivate(); broker.restore() }
})
