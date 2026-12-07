import { assert, test } from 'orca/testing'
import { clusterView, type ClusterNodeInput, type ClusterQueueInput } from './cluster-model'

const a = 'rabbit@a', b = 'rabbit@b', c = 'rabbit@c'
const nodes: ClusterNodeInput[] = [a, b, c].map(name => ({ name, running: true }))
const queue = (name: string, leader: string | null, online = [a, b, c]): ClusterQueueInput => ({
  name, vhost: '/shop', type: 'quorum', leader, members: [a, b, c], online
})
const balanced = [queue('orders.created', a), queue('orders.paid', b), queue('email.send', c)]

test('single node normalizes health counters and counts classic and quorum queues', () => {
  const view = clusterView([{
    name: a, running: true, mem_used: 12, mem_limit: 20, disk_free: 100, disk_free_limit: 50,
    fd_used: 4, fd_total: 20, sockets_used: 2, sockets_total: 10, uptime: 12345, proc_used: 123, proc_total: 1000
  }], [
    { name: 'orders.created', type: 'classic', node: a },
    { name: 'email.send', type: 'quorum', leader: a, members: [a], online: [a] }
  ])
  assert.deepEqual(view.nodes, [{
    name: a, running: true, memUsed: 12, memLimit: 20, memAlarm: false,
    diskFree: 100, diskLimit: 50, diskAlarm: false, fdUsed: 4, fdTotal: 20,
    socketsUsed: 2, socketsTotal: 10, procUsed: 123, procTotal: 1000, uptimeMs: 12345, partitions: [], leaders: 1, replicas: 0, classicQueues: 1
  }])
  assert.deepEqual(view.quorum, { total: 1, underReplicated: [], leaderless: [] })
  assert.deepEqual(view.imbalance, { kind: 'none' })
  assert.deepEqual(view.warnings, [])
})

test('three nodes with balanced quorum leaders are healthy', () => {
  const view = clusterView(nodes, balanced)
  assert.deepEqual(view.nodes.map(n => n.leaders), [1, 1, 1])
  assert.deepEqual(view.nodes.map(n => n.replicas), [2, 2, 2])
  assert.deepEqual(view.imbalance, { kind: 'none' })
  assert.deepEqual(view.warnings, [])
})

test('node down, offline members and leaderless queue warnings', () => {
  const view = clusterView([nodes[0], { ...nodes[1], running: false }, nodes[2]], [
    queue('orders.created', a, [a, c]), queue('orders.paid', null, [a, c]), queue('email.send', c, [a, c])
  ])
  assert.equal(view.quorum.underReplicated.length, 3)
  assert.deepEqual(view.quorum.leaderless, [{ queue: 'orders.paid', vhost: '/shop', members: [a, b, c], online: [a, c] }])
  assert.ok(view.warnings.includes('rabbit@b is not running'))
  assert.ok(view.warnings.includes('3 quorum queues have members offline'))
  assert.ok(view.warnings.includes('1 quorum queue has no leader'))
})

test('partition and resource alarms are surfaced', () => {
  const view = clusterView([{ ...nodes[0], partitions: [b], mem_alarm: true, disk_free_alarm: true }, ...nodes.slice(1)], balanced)
  assert.deepEqual(view.nodes[0].partitions, [b])
  assert.equal(view.warnings.length, 3)
  assert.ok(view.warnings.some(w => w.includes('partition') && w.includes(b)))
  assert.ok(view.warnings.includes('Memory alarm on rabbit@a'))
  assert.ok(view.warnings.includes('Disk alarm on rabbit@a'))
})

test('leader imbalance requires more than 60 percent and enough queues and nodes', () => {
  const view = clusterView(nodes, balanced.map(q => ({ ...q, leader: a })))
  assert.equal(view.imbalance.kind, 'leaders')
  assert.equal(clusterView(nodes, [queue('q1', a), queue('q2', a), queue('q3', null)]).imbalance.kind, 'leaders')
  assert.ok(view.warnings.some(w => w.includes('3 of 3 quorum leaders')))
  assert.deepEqual(clusterView(nodes, balanced.slice(0, 2).map(q => ({ ...q, leader: a }))).imbalance, { kind: 'none' })
  assert.deepEqual(clusterView([nodes[0]], balanced.map(q => ({ ...q, leader: a }))).imbalance, { kind: 'none' })
  assert.deepEqual(clusterView(nodes, [queue('q1', a), queue('q2', a), queue('q3', a), queue('q4', b), queue('q5', c)]).imbalance, { kind: 'none' })
})

test('missing replication metadata from overview does not produce false alarms', () => {
  const view = clusterView(nodes, [{ name: 'orders.created', type: 'quorum' }])
  assert.deepEqual(view.quorum, { total: 1, underReplicated: [], leaderless: [] })
  assert.deepEqual(view.warnings, [])
})
