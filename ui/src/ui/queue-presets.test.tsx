import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import type { DeclareQueueRequest } from '../actions'
import { healthy, sqsSnapshot } from '../fixtures'

const add = { type: 'Button', text: 'Add queue' }
const type = { type: 'RadioGroup', label: 'Type' }
const overflow = { label: 'Overflow' }
const args = { label: 'Arguments' }

async function queueForm({ readOnly = false, fail = false } = {}) {
  const requests: DeclareQueueRequest[] = []
  const view = await mount(panel, { host: mockHost({
    settings: { readOnly },
    requests: {
      'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy,
      'rmq.declareQueue': input => {
        requests.push(input)
        if (fail) throw new Error('Queue already exists.')
        return { ok: true }
      }
    }
  }) })
  await view.select({ label: 'Queue Visualizer views' }, 'queues')
  if (!readOnly) await view.press(add)
  return { view, requests }
}

test('classic sends only supplied arguments, preserving numeric limits and literal routing keys', async () => {
  const { view, requests } = await queueForm()
  try {
    assert.equal(view.valueOf(type), 'classic')
    assert.ok(view.find({ label: 'Limits and dead-lettering' }))
    assert.equal(view.find({ label: 'Delivery limit' }), null)
    assert.equal(view.find({ label: 'Max age' }), null)
    await view.type({ label: 'Name' }, 'orders.created')
    await view.press(add)
    assert.deepEqual(requests, [{ vhost: '/', name: 'orders.created', durable: true, autoDelete: false }])
    assert.ok(view.find({ text: 'Queue "orders.created" added.' }))
    await view.type({ label: 'Name' }, 'payments.capture')
    await view.type({ label: 'Virtual host' }, '/orders', { replace: true })
    await view.toggle({ label: 'Durable' })
    await view.toggle({ label: 'Auto delete' })
    await view.type({ label: 'Message TTL (ms)' }, '0')
    await view.type({ label: 'Expires (ms)' }, '5000')
    await view.type({ label: 'Max length' }, '100')
    await view.type({ label: 'Max length bytes' }, '24000')
    await view.select(overflow, 'reject-publish-dlx')
    await view.type({ label: 'Dead-letter exchange' }, 'payments.dlx')
    await view.type({ label: 'Dead-letter routing key' }, '123')
    await view.type(args, 'x-max-priority=5')
    await view.press(add)
    assert.deepEqual(requests[1], {
      vhost: '/orders', name: 'payments.capture', durable: false, autoDelete: true,
      arguments: {
        'x-message-ttl': 0, 'x-expires': 5000, 'x-max-length': 100, 'x-max-length-bytes': 24000,
        'x-overflow': 'reject-publish-dlx', 'x-dead-letter-exchange': 'payments.dlx',
        'x-dead-letter-routing-key': '123', 'x-max-priority': 5
      }
    })
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('quorum locks the switches and excludes the classic overflow option', async () => {
  const { view, requests } = await queueForm()
  try {
    await view.type({ label: 'Name' }, 'orders.created')
    await view.toggle({ label: 'Durable' })
    await view.toggle({ label: 'Auto delete' })
    await view.select(overflow, 'reject-publish-dlx')
    await view.select(type, 'quorum')
    assert.equal(view.find({ label: 'Durable' })?.disabled, true)
    assert.equal(view.find({ label: 'Durable' })?.props.checked, true)
    assert.equal(view.find({ label: 'Auto delete' })?.disabled, true)
    assert.equal(view.find({ label: 'Auto delete' })?.props.checked, false)
    assert.ok(view.find({ text: /always durable and never auto-delete/ }))
    assert.equal(view.valueOf(overflow), 'default')
    assert.deepEqual(view.find(overflow)?.props.options, [
      { value: 'default', label: 'Broker default' },
      { value: 'drop-head', label: 'drop-head' },
      { value: 'reject-publish', label: 'reject-publish' }
    ])
    await view.type({ label: 'Delivery limit' }, '5')
    await view.select(overflow, 'reject-publish')
    await view.press(add)
    assert.deepEqual(requests, [{
      vhost: '/', name: 'orders.created', durable: true, autoDelete: false,
      arguments: { 'x-queue-type': 'quorum', 'x-overflow': 'reject-publish', 'x-delivery-limit': 5 }
    }])
    await view.select(type, 'classic')
    assert.equal(view.find({ label: 'Delivery limit' }), null)
    assert.equal(view.valueOf({ label: 'Durable' }), false)
    assert.equal(view.valueOf({ label: 'Auto delete' }), true)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('stream keeps byte retention, hides incompatible presets and excludes their draft values', async () => {
  const { view, requests } = await queueForm()
  try {
    await view.type({ label: 'Name' }, 'orders.created')
    await view.toggle({ label: 'Durable' })
    await view.toggle({ label: 'Auto delete' })
    await view.select(type, 'quorum')
    await view.type({ label: 'Delivery limit' }, '-1')
    await view.type({ label: 'Message TTL (ms)' }, '3000')
    await view.type({ label: 'Max length' }, '100')
    await view.type({ label: 'Max length bytes' }, '20000000000')
    await view.type({ label: 'Dead-letter exchange' }, 'orders.dlx')
    await view.select(overflow, 'drop-head')
    await view.select(type, 'stream')
    for (const label of ['Message TTL (ms)', 'Expires (ms)', 'Max length', 'Overflow', 'Delivery limit', 'Dead-letter exchange', 'Dead-letter routing key']) {
      assert.equal(view.find({ label }), null, label)
    }
    assert.equal(view.find({ label: 'Durable' })?.disabled, true)
    assert.equal(view.find({ label: 'Auto delete' })?.disabled, true)
    assert.equal(view.find({ label: 'Durable' })?.props.checked, true)
    assert.equal(view.find({ label: 'Auto delete' })?.props.checked, false)
    await view.type({ label: 'Max age' }, '7D')
    await view.type({ label: 'Max segment size bytes' }, '100000000')
    await view.press(add)
    assert.deepEqual(requests, [{
      vhost: '/', name: 'orders.created', durable: true, autoDelete: false,
      arguments: { 'x-queue-type': 'stream', 'x-max-age': '7D', 'x-stream-max-segment-size-bytes': 100000000, 'x-max-length-bytes': 20000000000 }
    }])
    await view.select(type, 'quorum')
    assert.equal(view.valueOf({ label: 'Delivery limit' }), '-1')
    assert.equal(view.find({ label: 'Max segment size bytes' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('invalid numbers, duplicate keys and arguments incompatible with the type block both submit paths', async () => {
  const { view, requests } = await queueForm()
  try {
    await view.type({ label: 'Name' }, 'payments.capture')
    const length = { label: 'Max length' }
    for (const invalid of ['1.2', '-1', '9007199254740992', 'lots']) {
      await view.type(length, invalid, { replace: true })
      assert.equal(view.find(length)?.props.invalid, true)
      assert.equal(view.find(add)?.disabled, true)
    }
    await view.type(length, '10', { replace: true })
    await view.type(args, 'x-max-length = 100')
    assert.ok(view.find({ text: /Duplicate key "x-max-length"/ }))
    assert.equal(view.find(add)?.disabled, true)
    await view.submit({ label: 'Name' })
    await view.select(type, 'quorum')
    await view.type(args, 'x-queue-type=stream', { replace: true })
    assert.ok(view.find({ text: /x-queue-type/ }))
    assert.equal(view.find(add)?.disabled, true)
    await view.type(args, 'x-overflow=reject-publish-dlx', { replace: true })
    assert.equal(view.find(add)?.disabled, true)
    await view.select(type, 'stream')
    await view.type(args, 'x-message-ttl=100', { replace: true })
    assert.ok(view.find({ text: /x-message-ttl/ }))
    assert.equal(view.find(add)?.disabled, true)
    await view.type(args, '', { replace: true })
    assert.equal(view.find(add)?.disabled, false)
    assert.deepEqual(requests, [])
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('declaration errors keep the queue and presets available for correction', async () => {
  const { view, requests } = await queueForm({ fail: true })
  try {
    await view.select(type, 'stream')
    await view.type({ label: 'Max age' }, '12h')
    await view.type({ label: 'Name' }, 'orders.created', { submit: true })
    assert.equal(requests.length, 1)
    assert.ok(view.find({ text: 'Queue already exists.' }))
    assert.equal(view.valueOf({ label: 'Name' }), 'orders.created')
    assert.equal(view.valueOf({ label: 'Max age' }), '12h')
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('SQS keeps its original queue form without RabbitMQ controls or draft arguments', async () => {
  const { view, requests } = await queueForm()
  try {
    await view.select(type, 'quorum')
    await view.type({ label: 'Delivery limit' }, '3')
    await view.type(args, 'x-message-ttl=1000')
    await view.post('rmq.updated', sqsSnapshot)
    assert.equal(view.find(type), null)
    assert.equal(view.find({ label: 'Limits and dead-lettering' }), null)
    assert.equal(view.find({ label: 'Delivery limit' }), null)
    assert.equal(view.find({ label: 'Durable' })?.disabled, false)
    assert.equal(view.find({ label: 'Auto delete' })?.disabled, false)
    assert.equal(view.valueOf(args), '')
    await view.type({ label: 'Name' }, 'orders')
    await view.type(args, 'delaySeconds=2')
    await view.press(add)
    assert.deepEqual(requests, [{ vhost: '/', name: 'orders', durable: true, autoDelete: false, arguments: { delaySeconds: 2 } }])
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('read-only mode hides Add queue and presets', async () => {
  const { view, requests } = await queueForm({ readOnly: true })
  try {
    assert.equal(view.find(add), null)
    assert.equal(view.find(type), null)
    assert.equal(view.find({ label: 'Limits and dead-lettering' }), null)
    assert.deepEqual(requests, [])
  } finally { await view.unmount() }
})
