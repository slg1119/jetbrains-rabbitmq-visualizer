// Pure cluster-health view from Management API node and queue objects.
import type { RawNode, RawQueue } from './model'

export type ClusterNodeInput = RawNode & {
  fd_used?: number
  fd_total?: number
  sockets_used?: number
  sockets_total?: number
  proc_used?: number
  proc_total?: number
  uptime?: number
  partitions?: string[]
}
export type ClusterQueueInput = RawQueue & {
  type?: string
  node?: string
  leader?: string | null
  members?: string[]
  online?: string[]
}
export type ClusterNode = {
  name: string; running: boolean
  memUsed: number; memLimit: number; memAlarm: boolean
  diskFree: number; diskLimit: number; diskAlarm: boolean
  fdUsed: number; fdTotal: number; socketsUsed: number; socketsTotal: number
  procUsed: number; procTotal: number
  uptimeMs: number; partitions: string[]
  leaders: number; replicas: number; classicQueues: number
}
export type QuorumQueue = { queue: string; vhost: string; members: string[]; online: string[] }
export type ClusterQuorum = { total: number; underReplicated: QuorumQueue[]; leaderless: QuorumQueue[] }
export type ClusterImbalance = { kind: 'none' } | { kind: 'leaders'; detail: string }
export type ClusterView = {
  nodes: ClusterNode[]
  quorum: ClusterQuorum
  imbalance: ClusterImbalance
  warnings: string[]
}

const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : 0
const names = (v: unknown): string[] => Array.isArray(v) ? [...new Set(v.filter((n): n is string => typeof n === 'string' && !!n))].sort() : []
const queueCount = (n: number) => `${n} quorum queue${n === 1 ? '' : 's'}`

export function clusterView(nodes: readonly ClusterNodeInput[], queues: readonly ClusterQueueInput[]): ClusterView {
  const mapped: ClusterNode[] = nodes.map(n => ({
    name: n.name ?? 'unknown', running: n.running !== false,
    memUsed: num(n.mem_used), memLimit: num(n.mem_limit), memAlarm: n.mem_alarm === true,
    diskFree: num(n.disk_free), diskLimit: num(n.disk_free_limit), diskAlarm: n.disk_free_alarm === true,
    fdUsed: num(n.fd_used), fdTotal: num(n.fd_total), socketsUsed: num(n.sockets_used), socketsTotal: num(n.sockets_total),
    procUsed: num(n.proc_used), procTotal: num(n.proc_total),
    uptimeMs: num(n.uptime), partitions: names(n.partitions), leaders: 0, replicas: 0, classicQueues: 0
  }))
  const byName = new Map(mapped.map(n => [n.name, n]))
  const quorum: ClusterQuorum = { total: 0, underReplicated: [], leaderless: [] }
  const leaderCounts = new Map<string, number>()
  for (const q of queues) {
    if (q.type === 'classic') {
      const n = byName.get(q.node ?? '')
      if (n) n.classicQueues++
    }
    if (q.type !== 'quorum') continue
    quorum.total++
    const row: QuorumQueue = { queue: q.name ?? '', vhost: q.vhost ?? '/', members: names(q.members), online: names(q.online) }
    for (const member of row.members) {
      const n = byName.get(member)
      if (n && member !== q.leader) n.replicas++
    }
    // The overview request currently omits replication columns: absent metadata is not evidence of an outage.
    if (Array.isArray(q.members) && Array.isArray(q.online) && row.members.some(member => !row.online.includes(member)))
      quorum.underReplicated.push(row)
    if (typeof q.leader === 'string' && q.leader) {
      const n = byName.get(q.leader)
      if (n) n.leaders++
      leaderCounts.set(q.leader, (leaderCounts.get(q.leader) ?? 0) + 1)
    } else if (q.leader !== undefined || Array.isArray(q.members) || Array.isArray(q.online)) {
      quorum.leaderless.push(row)
    }
  }
  const warnings: string[] = []
  for (const n of mapped) {
    if (!n.running) warnings.push(`${n.name} is not running`)
    if (n.memAlarm) warnings.push(`Memory alarm on ${n.name}`)
    if (n.diskAlarm) warnings.push(`Disk alarm on ${n.name}`)
    if (n.partitions.length) warnings.push(`${n.name} reports a network partition with ${n.partitions.join(', ')}`)
  }
  if (quorum.underReplicated.length) {
    const count = quorum.underReplicated.length
    warnings.push(`${queueCount(count)} ${count === 1 ? 'has' : 'have'} members offline`)
  }
  if (quorum.leaderless.length) {
    const count = quorum.leaderless.length
    warnings.push(`${queueCount(count)} ${count === 1 ? 'has' : 'have'} no leader`)
  }
  let imbalance: ClusterImbalance = { kind: 'none' }
  const leaders = [...leaderCounts.values()].reduce((sum, count) => sum + count, 0)
  if (quorum.total >= 3 && mapped.length >= 2 && leaders > 0) {
    const heavy = mapped.find(n => n.leaders / leaders > 0.6)
    if (heavy) {
      const detail = `${heavy.name} holds ${heavy.leaders} of ${leaders} quorum leaders (${Math.round(heavy.leaders / leaders * 100)}%)`
      imbalance = { kind: 'leaders', detail }
      warnings.push(detail)
    }
  }
  return { nodes: mapped, quorum, imbalance, warnings }
}
