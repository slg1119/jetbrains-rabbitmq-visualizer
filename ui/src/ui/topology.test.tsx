import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy, jobsDetail, eventsDetail } from '../fixtures'
import { topology } from '../fixtures-topology'
import type { AdminResult } from '../protocol-admin'

const host = (admin: Partial<Record<string, AdminResult>> = {}) => mockHost({
  requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.topology': () => topology,
    'rmq.queue': () => jobsDetail, 'rmq.exchange': () => eventsDetail,
    'rmq.admin': ({ section }: { section: string }) => admin[section] ?? { section, rows: [] }
  } as never
})
const key = (...parts: unknown[]) => JSON.stringify(parts)

test('Topology tab draws the routing tree and Enter on a queue opens its detail', async () => {
  const view = await mount(panel, { host: host() })
  try {
    await view.select({ label: 'RabbitMQ views' }, 'topology')
    const tree = view.find({ type: 'Tree', label: 'Routing tree' })
    assert.ok(tree, 'routing tree drawn')
    assert.ok(view.find({ text: /3 exchanges · 3 bindings · 4 queues/ }))
    await view.expand({ label: 'Routing tree' }, key('x', '/', 'events'))
    await view.expand({ label: 'Routing tree' }, key('r', '/', 'events', 'job.*'))
    await view.activateItem({ label: 'Routing tree' }, key('d', '/', 'events', 'job.*', 'queue', 'jobs', 0))
    assert.equal(view.valueOf({ label: 'RabbitMQ views' }), 'queues')
    assert.equal(view.rowsOf({ label: 'Consumers' }).length, 1, 'queue detail shows')
    assert.deepEqual(view.persisted.plugin.selectedQueue, { vhost: '/', name: 'jobs' })
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Dead-letter view warns about DLQs with messages; selecting an exchange offers to open it', async () => {
  const view = await mount(panel, { host: host(), persisted: { plugin: { activeTab: 'topology' } } })
  try {
    await view.select({ label: 'Topology view' }, 'dlx')
    assert.ok(view.find({ type: 'Tree', label: 'Dead-letter chains' }))
    assert.ok(view.find({ type: 'Callout', label: '1 DLQ with messages' }) ?? view.find({ text: '1 DLQ with messages' }))
    assert.equal(view.persisted.plugin.topologyView, 'dlx')
    await view.select({ label: 'Topology view' }, 'routing')
    await view.selectItem({ label: 'Routing tree' }, key('x', '/', 'events'))
    await view.press({ type: 'Button', text: 'Open exchange events' })
    assert.equal(view.valueOf({ label: 'RabbitMQ views' }), 'exchanges')
    assert.equal(view.rowsOf({ label: 'Bindings' }).length, 1)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Admin tab lists users without password fields and shows a Callout when denied', async () => {
  const view = await mount(panel, { host: host({
    users: { section: 'users', rows: [{ name: 'guest', tags: 'administrator' }] },
    policies: { section: 'policies', rows: [], denied: 'Authentication failed (401) for user "guest"' }
  }) })
  try {
    await view.select({ label: 'RabbitMQ views' }, 'admin')
    await view.select({ label: 'Admin sections' }, 'users')
    assert.equal(view.rowsOf({ label: 'Users' }).length, 1)
    const drawn = JSON.stringify(view.find({ type: 'Table', label: 'Users' }))
    assert.equal(/password|hash/i.test(drawn), false)
    assert.ok(drawn.includes('administrator'))
    await view.select({ label: 'Admin sections' }, 'policies')
    assert.ok(view.find({ text: 'Not available for this user' }) ?? view.find({ label: 'Not available for this user' }))
    assert.equal(view.persisted.plugin.adminSection, 'policies')
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})
