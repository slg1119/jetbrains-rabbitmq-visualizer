import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy } from '../fixtures'
import { clusterView } from '../cluster-model'
import { ClusterView } from './cluster'

test('Cluster is selectable from More and refreshes through the read-only request', async () => {
  let calls = 0
  const data = clusterView([
    { name: 'rabbit@shop-a', proc_used: 80, proc_total: 1000, uptime: 3600000, mem_used: 100, mem_limit: 200, disk_free: 300, disk_free_limit: 100 },
    { name: 'rabbit@shop-b', running: false, partitions: ['rabbit@shop-a'] }
  ], [{ name: 'orders.created', type: 'quorum', leader: 'rabbit@shop-a', members: ['rabbit@shop-a', 'rabbit@shop-b'] }])
  const host = mockHost({ requests: {
    'rmq.snapshot': () => healthy,
    'rmq.refresh': () => healthy,
    'rmq.cluster': () => { calls++; return data }
  } as never })
  const view = await mount(panel, { host })
  try {
    await view.select({label:'Queue Visualizer views'},'cluster')
    for (const text of ['Cluster nodes', 'Queues by node', 'Running', 'Uptime 1h 0m', 'Down', 'Uptime —', 'Network partition: rabbit@shop-a', '0 classic · 1 quorum leaders · 0 replicas', '0 classic · 0 quorum leaders · 1 replicas']) {
      assert.ok(view.find({ text }), text)
    }
    assert.equal(calls, 1)
    await view.press({ label: 'Refresh now' })
    assert.equal(calls, 2)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('single node cluster explains the topology', async () => {
  const data = clusterView([{ name: 'rabbit@shop' }], [])
  const view = await mount({ default: () => <ClusterView data={data}/> }, { host: mockHost({}) })
  try {
    assert.ok(view.find({ text: 'Single node' }))
    assert.ok(view.find({ text: 'rabbit@shop' }))
    assert.ok(view.find({ text: 'Warnings' }))
    assert.ok(view.find({ text: 'No warnings' }))
  } finally { await view.unmount() }
})
