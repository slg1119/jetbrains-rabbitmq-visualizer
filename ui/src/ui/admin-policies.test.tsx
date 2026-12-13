import { assert, hostError, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy, sqsSnapshot } from '../fixtures'
import { topology } from '../fixtures-topology'
import type { AdminResult, PolicyTarget, PutPolicyRequest } from '../protocol-admin'

const target = { vhost: '/', name: 'jobs.ttl' }
const definition = {
  'message-ttl': 0, 'max-length': 120, 'max-length-bytes': 4096, overflow: 'reject-publish',
  'dead-letter-exchange': 'jobs.dlx', 'dead-letter-routing-key': 'jobs.dlq', expires: 60000, 'delivery-limit': 3,
  'ha-mode': 'nodes', 'ha-params': ['a', 'b'], custom: true, label: '42'
}
const row = { ...target, pattern: '^jobs', applyTo: 'queues', priority: 4, definition: JSON.stringify(definition) }

async function admin(options: { readOnly?: boolean; savedReadOnly?: boolean; denied?: string; sqs?: boolean; empty?: boolean; fail?: boolean; definition?: string } = {}) {
  const snapshot = options.sqs ? sqsSnapshot : options.savedReadOnly ? { ...healthy, profile: {
    id: 'orders', name: 'Orders', kind: 'saved' as const, url: 'https://orders.example', username: 'reader',
    vhost: '/', readOnly: true, pinned: false, detected: null
  } } : healthy
  const saves: PutPolicyRequest[] = [], deletes: PolicyTarget[] = []
  let rows: AdminResult['rows'] = options.empty ? [] : [{ ...row, definition: options.definition ?? row.definition }]
  const reads: string[] = []
  const host = mockHost({ settings: { readOnly: !!options.readOnly }, requests: {
    'rmq.snapshot': () => snapshot, 'rmq.refresh': () => snapshot,
    'ide.capabilities': () => ({ capabilities: [] }),
    'rmq.mcpStatus': () => ({ running: false, address: null, clients: 0, allowWrites: false }),
    'rmq.topology': () => topology,
    'rmq.admin': ({ section }) => {
      reads.push(section)
      if (section !== 'policies') return { section, rows: [] }
      return options.denied ? { section, rows: [], denied: options.denied } : { section, rows }
    },
    'rmq.putPolicy': input => {
      saves.push(input)
      if (options.fail) throw hostError('action_failed', 'RabbitMQ rejected this definition.')
      rows = [{ ...input, definition: JSON.stringify(input.definition) }]
      return {}
    },
    'rmq.deletePolicy': input => {
      deletes.push(input)
      if (options.fail) throw hostError('not_permitted', 'A policymaker or administrator tag is required.')
      rows = []
      return {}
    }
  } })
  const view = await mount(panel, { host, persisted: { plugin: { activeTab: 'admin' } } })
  return { view, saves, deletes, reads }
}

test('Add policy previews matching queues in the chosen vhost and saves typed fields', async () => {
  const { view, saves, reads } = await admin({ empty: true })
  try {
    assert.ok(view.find({ text: 'No policies.' }))
    await view.press({ text: 'Add policy' })
    assert.deepEqual(view.errors, [])
    assert.equal(view.valueOf({ label: 'Virtual host' }), '/')
    await view.type({ label: 'Name' }, 'job-limits')
    await view.type({ label: 'Pattern' }, '^jobs')
    assert.ok(view.find({ text: 'matches 2 queues' }))
    await view.type({ label: 'Virtual host' }, 'events', { replace: true })
    assert.ok(view.find({ text: 'matches 0 queues' }))
    await view.select({ label: 'Apply to' }, 'exchanges')
    assert.equal(view.find({ text: /matches \d/ }), null)
    await view.select({ label: 'Apply to' }, 'queues')
    await view.type({ label: 'Priority' }, '5', { replace: true })
    await view.type({ label: 'Message TTL (ms)' }, '0')
    await view.type({ label: 'Max length' }, '120')
    await view.type({ label: 'Max length bytes' }, '4096')
    await view.select({ label: 'Overflow' }, 'reject-publish-dlx')
    await view.type({ label: 'Dead-letter exchange' }, 'orders.dlx')
    await view.type({ label: 'Dead-letter routing key' }, '42')
    await view.type({ label: 'Expires (ms)' }, '60000')
    await view.type({ label: 'Delivery limit' }, '-1')
    await view.type({ label: 'Other keys' }, 'custom=true\nlimit=99\nmode=lazy')
    assert.equal(view.find({ label: 'Queue type' }), null)
    await view.press({ text: 'Save policy' })
    assert.deepEqual(saves, [{
      vhost: 'events', name: 'job-limits', pattern: '^jobs', applyTo: 'queues', priority: 5,
      definition: { 'message-ttl': 0, 'max-length': 120, 'max-length-bytes': 4096, overflow: 'reject-publish-dlx',
        'dead-letter-exchange': 'orders.dlx', 'dead-letter-routing-key': '42', expires: 60000, 'delivery-limit': -1,
        custom: true, limit: 99, mode: 'lazy' }
    }])
    assert.ok(view.find({ text: 'Policy "job-limits" saved.' }))
    assert.ok(view.find({ text: 'job-limits' }))
    assert.equal(reads.filter(s => s === 'policies').length, 2)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Edit policy fixes name and vhost and round-trips preset, list and literal values', async () => {
  const { view, saves } = await admin()
  try {
    assert.deepEqual(view.errors, [])
    // Each entry can wrap onto its own line without splitting hyphenated values.
    assert.ok(view.find({ type: 'Code', text: 'overflow: reject-publish' }))
    assert.ok(view.find({ type: 'Code', text: 'ha-params: ["a","b"]' }))
    await view.press({ text: 'Edit' })
    assert.ok(view.find({ type: 'Button', text: 'Delete' })?.disabled)
    assert.ok(view.find({ label: 'Virtual host' })?.disabled)
    assert.ok(view.find({ label: 'Name' })?.disabled)
    assert.equal(view.find({ label: 'Virtual host' })?.props.value, '/')
    assert.equal(view.find({ label: 'Name' })?.props.value, 'jobs.ttl')
    for (const [label, value] of Object.entries({
      Pattern: '^jobs', 'Apply to': 'queues', Priority: '4',
      'Message TTL (ms)': '0', 'Max length': '120', 'Max length bytes': '4096', Overflow: 'reject-publish',
      'Dead-letter exchange': 'jobs.dlx', 'Dead-letter routing key': 'jobs.dlq', 'Expires (ms)': '60000',
      'Delivery limit': '3', 'Other keys': 'ha-mode=nodes\nha-params=["a","b"]\ncustom=true\nlabel="42"'
    })) assert.equal(view.valueOf({ label }), value, label)
    await view.type({ label: 'Pattern' }, '^jobs$', { replace: true })
    assert.ok(view.find({ text: 'matches 1 queue' }))
    await view.select({ label: 'Apply to' }, 'all')
    await view.press({ text: 'Save policy' })
    assert.deepEqual(saves, [{ ...target, pattern: '^jobs$', applyTo: 'all', priority: 4, definition }])
    assert.ok(view.find({ text: 'Policy "jobs.ttl" saved.' }))
    assert.equal(view.find({ text: 'Save policy' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('policy validation catches an invalid pattern, priority, numbers and duplicate keys before saving', async () => {
  const { view, saves } = await admin()
  try {
    await view.press({ text: 'Add policy' })
    const rejects = async (text: RegExp) => {
      await view.press({ text: 'Save policy' })
      assert.ok(view.find({ text }), String(text))
      assert.deepEqual(saves, [])
    }
    await rejects(/Name must be a non-empty string/)
    await view.type({ label: 'Name' }, 'test')
    await rejects(/Pattern must be a non-empty string/)
    await view.type({ label: 'Pattern' }, '[')
    await rejects(/valid regular expression/)
    await view.type({ label: 'Pattern' }, '.*', { replace: true })
    await view.type({ label: 'Priority' }, '1.5', { replace: true })
    await rejects(/Priority must be an integer/)
    await view.type({ label: 'Priority' }, '0', { replace: true })
    await rejects(/Definition must be a non-empty object/)
    await view.type({ label: 'Max length' }, 'none')
    await rejects(/Max length must be an integer/)
    await view.type({ label: 'Max length' }, '10', { replace: true })
    await view.type({ label: 'Other keys' }, 'missing key')
    await rejects(/expected key=value/)
    await view.type({ label: 'Other keys' }, 'max-length=42', { replace: true })
    await rejects(/Duplicate key "max-length"/)
    await view.press({ text: 'Cancel' })
    assert.equal(view.find({ text: /Duplicate key/ }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('clearing a preset preserves the default exchange and a long list of other values', async () => {
  const keep = { 'dead-letter-exchange': '', 'ha-params': Array.from({ length: 90 }, (_, i) => 'node-' + i) }
  const { view, saves } = await admin({ definition: JSON.stringify({ overflow: 'drop-head', ...keep }) })
  try {
    await view.press({ text: 'Edit' })
    assert.equal(view.valueOf({ label: 'Overflow' }), 'drop-head')
    await view.select({ label: 'Overflow' }, '@unset')
    await view.press({ text: 'Save policy' })
    assert.deepEqual(saves.map(input => input.definition), [keep])
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('Delete policy cancels or confirms by name and reloads the list on success', async () => {
  const { view, deletes, reads } = await admin()
  try {
    await view.press({ text: 'Delete' })
    assert.ok(view.find({ text: 'Confirm delete jobs.ttl' }))
    await view.press({ text: 'Cancel' })
    assert.equal(view.find({ text: 'Confirm delete jobs.ttl' }), null)
    await view.press({ text: 'Delete' })
    assert.deepEqual(deletes, [])
    await view.press({ text: 'Confirm delete jobs.ttl' })
    assert.deepEqual(deletes, [target])
    assert.ok(view.find({ text: 'Policy "jobs.ttl" deleted.' }))
    assert.ok(view.find({ text: 'No policies.' }))
    assert.equal(reads.filter(s => s === 'policies').length, 2)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('policy request failures keep the draft or row and report the worker error', async () => {
  const { view, reads } = await admin({ fail: true })
  try {
    await view.press({ text: 'Edit' })
    await view.press({ text: 'Save policy' })
    assert.ok(view.find({ text: /RabbitMQ rejected this definition/ }))
    assert.equal(view.find({ label: 'Name' })?.props.value, target.name)
    await view.press({ text: 'Cancel' })
    await view.press({ text: 'Delete' })
    await view.press({ text: 'Confirm delete jobs.ttl' })
    assert.ok(view.find({ text: /policymaker or administrator tag/ }))
    assert.ok(view.find({ text: 'jobs.ttl' }))
    assert.equal(reads.filter(s => s === 'policies').length, 1)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('policy controls stay hidden for read-only, denied and SQS profiles', async () => {
  for (const options of [{ readOnly: true }, { savedReadOnly: true }, { denied: 'Access denied' }, { sqs: true }]) {
    const { view } = await admin(options)
    try {
      if (options.readOnly || options.savedReadOnly) assert.ok(view.find({ text: 'jobs.ttl' }))
      if (options.denied) assert.ok(view.find({ text: /policymaker or administrator/ }))
      if (options.sqs) assert.equal(view.find({ text: 'Admin' }), null)
      for (const text of ['Add policy', 'Edit', 'Delete', 'Save policy']) assert.equal(view.find({ type: 'Button', text }), null)
      assert.deepEqual(view.errors, [])
    } finally { await view.unmount() }
  }
})

test('a truncated policy definition cannot be saved as an empty replacement', async () => {
  const { view, saves } = await admin({ definition: '{"message-ttl":60…' })
  try {
    await view.press({ text: 'Edit' })
    assert.ok(view.find({ text: /cannot be edited without losing data/ }))
    assert.equal(view.find({ text: 'Save policy' }), null)
    assert.deepEqual(saves, [])
  } finally { await view.unmount() }
})
