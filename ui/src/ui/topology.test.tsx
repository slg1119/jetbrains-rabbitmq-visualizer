import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy, jobsDetail, eventsDetail } from '../fixtures'
import { topology } from '../fixtures-topology'
import type { AdminResult } from '../protocol-admin'

const host = (admin: Partial<Record<string, AdminResult>> = {}, topo = topology) => mockHost({
  requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.topology': () => topo,
    'rmq.queue': () => jobsDetail, 'rmq.exchange': () => eventsDetail,
    'rmq.mcpStatus': () => ({ running: true, address: 'http://127.0.0.1:15690/mcp', clients: 0, allowWrites: false }),
    'rmq.admin': ({ section }: { section: string }) => admin[section] ?? { section, rows: [] }
  } as never
})
test('Topology tab draws routing rows and a queue link opens its detail', async () => {
  const view = await mount(panel, { host: host() })
  try {
    await view.select({ label: 'Queue Visualizer views' }, 'topology')
    assert.ok(view.find({ text: '3 exchanges · 4 queues' }))
    assert.ok(view.find({ text: 'job.*' }))
    await view.press({ label: 'Collapse events' })
    assert.ok(!view.find({ text: 'job.*' }))
    await view.press({ label: 'Expand events' })
    await view.press({ type: 'Button', text: 'jobs' })
    assert.equal(view.valueOf({ label: 'Queue Visualizer views' }), 'queues')
    await view.press({label:'Queue actions'})
    await view.press({type:'Button',text:'Consumers'})
    assert.ok(view.find({text:/Prefetch/}), 'queue detail shows')
    assert.deepEqual(view.persisted.plugin.selectedQueue, { vhost: '/', name: 'jobs' })
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Dead-letter view warns about DLQs with messages; exchange link opens detail', async () => {
  const view = await mount(panel, { host: host(), persisted: { plugin: { activeTab: 'topology' } } })
  try {
    await view.press({ text: 'Dead letters' })
    assert.ok(view.find({ text: 'Dead-letter chains' }))
    assert.ok(view.find({ type: 'Callout', label: '1 DLQ with messages' }) ?? view.find({ text: '1 DLQ with messages' }))
    assert.equal(view.persisted.plugin.topologyView, 'dlx')
    await view.press({ text: 'Routing' })
    await view.press({ type: 'Button', text: 'events' })
    assert.equal(view.valueOf({ label: 'Queue Visualizer views' }), 'exchanges')
    assert.ok(view.find({ text: 'Bindings' }))
    assert.ok(view.find({ text: 'jobs' }))
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Dead-letter cycle warning opens the matching chain', async () => {
  const cyclic = { ...topology, queues: topology.queues.map(q => q.name === 'jobs' ? { ...q, dlx: '', dlxRoutingKey: 'jobs' } : q) }
  const view = await mount(panel, { host: host({}, cyclic), persisted: { plugin: { activeTab: 'topology' } } })
  try {
    assert.ok(view.find({ text: 'Dead-letter cycle' }))
    await view.press({ text: 'Show' })
    assert.equal(view.persisted.plugin.topologyView, 'dlx')
    assert.equal(view.persisted.plugin.topologyFilter, 'jobs')
    assert.ok(view.find({ text: 'jobs ↺' }))
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('Admin tab lists users without password fields and shows a Callout when denied', async () => {
  const view = await mount(panel, { host: host({
    users: { section: 'users', rows: [{ name: 'guest', tags: 'administrator' }] },
    policies: { section: 'policies', rows: [], denied: 'Authentication failed (401) for user "guest"' }
  }) })
  try {
    await view.select({label:'Queue Visualizer views'},'admin')
    assert.ok(view.find({ text: 'Admin' }))
    assert.ok(view.find({ text: 'guest' }))
    const drawn = JSON.stringify(view.find({ text: 'administrator' }))
    assert.equal(/password|hash/i.test(drawn), false)
    assert.ok(drawn.includes('administrator'))
    assert.ok(view.find({ text: 'Not available for this user' }) ?? view.find({ label: 'Not available for this user' }))
    assert.equal(view.find({ label: 'Admin sections' }), null)
    await view.press({label:'Sort Users'})
    await view.press({text:'Permissions'})
    assert.ok(view.find({label:'Permissions'}))
    await view.press({text:'Close'})
    assert.equal(view.find({label:'Permissions'}),null)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Admin user rows summarize permission vhosts and non-empty patterns', async () => {
  const view = await mount(panel, { host: host({
    vhosts: { section: 'vhosts', rows: [{ name: '/' }, { name: 'staging' }, { name: 'events' }] },
    users: { section: 'users', rows: ['admin', 'monitoring', 'app-orders', 'app-events', 'subset', 'unassigned'].map(name => ({ name, tags: '(none)' })) },
    permissions: { section: 'permissions', rows: [
      ...['/', 'staging', 'events'].map(vhost => ({ user: 'admin', vhost, configure: '.*', write: '.*', read: '.*' })),
      { user: 'monitoring', vhost: '/', configure: '', write: '', read: '' },
      { user: 'app-orders', vhost: '/', configure: '^orders', write: '^orders', read: '^orders' },
      { user: 'app-events', vhost: '/', configure: '', write: '^events', read: '^events' },
      { user: 'subset', vhost: 'staging', configure: '', write: '', read: '.*' },
      { user: 'subset', vhost: 'events', configure: '', write: '', read: '.*' }
    ] }
  }), persisted: { plugin: { activeTab: 'admin' } } })
  try {
    for (const summary of ['all vhosts', '/', '/ · configure write read', '/ · write read', 'events, staging']) {
      assert.ok(view.find({ type: 'Text', text: summary }), summary)
    }
    assert.ok(view.find({ text: 'unassigned' }))
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('Admin access summary does not claim all vhosts when vhost listing is denied', async () => {
  const view = await mount(panel, { host: host({
    vhosts: { section: 'vhosts', rows: [], denied: 'Unauthorized' },
    users: { section: 'users', rows: [{ name: 'app', tags: '(none)' }] },
    permissions: { section: 'permissions', rows: ['/', 'staging'].map(vhost => ({ user: 'app', vhost, configure: '', write: '.*', read: '.*' })) }
  }), persisted: { plugin: { activeTab: 'admin' } } })
  try {
    assert.ok(view.find({ text: '/, staging' }))
    assert.equal(view.find({ text: 'all vhosts' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})
