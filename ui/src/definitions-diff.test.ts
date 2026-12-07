import { assert, test } from 'orca/testing'
import { diffDefinitions, formatDefinitions, normalizeDefinitions } from './definitions-diff'

const queue = { name: 'orders.created', vhost: '/shop', durable: true, auto_delete: false, arguments: { 'x-message-ttl': 1000, 'x-max-length': 100 } }
const binding = { vhost: '/shop', source: 'orders', destination: 'orders.created', destination_type: 'queue', routing_key: 'created', arguments: {} }
const base = {
  vhosts: [{ name: '/shop' }], queues: [queue],
  exchanges: [{ name: 'orders', vhost: '/shop', type: 'topic', durable: true, internal: false, arguments: {} }],
  bindings: [binding], policies: [{ vhost: '/shop', name: 'orders-ttl', pattern: '^orders', 'apply-to': 'queues', definition: { 'message-ttl': 1000 }, priority: 0 }]
}

test('identical definitions with different ordering and runtime fields have no diff', () => {
  const broker = { ...base, queues: [{
    ...queue, arguments: { 'x-max-length': 100, 'x-message-ttl': 1000 }, state: 'running', messages: 42
  }] }
  for (const diff of Object.values(diffDefinitions(base, broker))) assert.deepEqual(diff, { added: [], removed: [], changed: [] })
  assert.equal(formatDefinitions(base), formatDefinitions(broker))
})

test('extra broker queue is added', () => {
  const extra = { ...queue, name: 'email.send' }
  const diff = diffDefinitions(base, { ...base, queues: [extra, queue] })
  assert.deepEqual(diff.queues.added, [extra])
  assert.deepEqual(diff.queues.removed, [])
})

test('missing broker binding is removed', () => {
  assert.deepEqual(diffDefinitions(base, { ...base, bindings: [] }).bindings.removed, [binding])
})

test('changed queue arguments are compared as objects', () => {
  const changed = { ...queue, arguments: { ...queue.arguments, 'x-message-ttl': 2000 } }
  assert.deepEqual(diffDefinitions(base, { ...base, queues: [changed] }).queues.changed, [{
    key: '/shop/orders.created', file: queue, broker: changed, fields: ['arguments']
  }])
})

test('account data, password-related keys and server-only fields never reach output', () => {
  const raw = {
    ...base, rabbit_version: '4.2', users: [{ name: 'fictional-user', password_hash: 'fictional-secret' }],
    permissions: [{ user: 'fictional-user' }], topic_permissions: [], parameters: [], global_parameters: [],
    queues: [{ ...queue, password: 'fictional-secret', messages: 100, state: 'running',
      arguments: { ...queue.arguments, 'x-password': 'fictional-secret', nested: { password_hash: 'fictional-secret', keep: true } }
    }]
  }
  const formatted = formatDefinitions(raw)
  for (const excluded of ['fictional-user', 'fictional-secret', 'password', 'users', 'permissions', 'rabbit_version', 'messages', 'state'])
    assert.ok(!formatted.includes(excluded))
  assert.deepEqual(normalizeDefinitions(raw).queues[0].arguments, { ...queue.arguments, nested: { keep: true } })
  assert.equal(formatDefinitions(JSON.parse(formatted)), formatted)
  assert.ok(!JSON.stringify(diffDefinitions(base, raw)).includes('fictional-secret'))
})

test('duplicate binding identities compare equal arguments first and report changed keys', () => {
  const first = { ...binding, arguments: { 'x-match': 'all' } }
  const second = { ...binding, arguments: { 'x-match': 'any' } }
  const third = { ...binding, arguments: { 'x-match': 'all-with-x' } }
  const diff = diffDefinitions({ bindings: [first, second] }, { bindings: [third, second] }).bindings
  assert.deepEqual(diff, { added: [], removed: [], changed: [{
    key: '/shop/orders→orders.created(queue)#created', file: first, broker: third, fields: ['arguments']
  }] })
})

test('normalization sorts lists and handles non-object input', () => {
  assert.equal(formatDefinitions({ queues: [queue, { ...queue, name: 'email.send' }] }),
    formatDefinitions({ queues: [{ ...queue, name: 'email.send' }, queue] }))
  assert.deepEqual(normalizeDefinitions(null), { vhosts: [], queues: [], exchanges: [], bindings: [], policies: [] })
})
