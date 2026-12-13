// Read-only cluster health, refreshed by the panel's normal tick.
import { Text, Progress, Skeleton } from 'orca'
import { formatBytes, formatInt } from '../model'
import type { ClusterView as ClusterData } from '../cluster-model'
import { Badge, KitBox, ListRow, SectionHeader } from './kit'
import { Links } from './links'

function uptime(ms: number) {
  const minutes = Math.floor(ms / 60000)
  const days = Math.floor(minutes / 1440)
  const hours = Math.floor(minutes / 60) % 24
  return ms <= 0 ? '—' : days ? `${days}d ${hours}h` : hours ? `${hours}h ${minutes % 60}m` : `${minutes}m`
}

function ResourceBar({ label, value, limit, alarm, free = false }: { label: string; value: number; limit: number; alarm: boolean; free?: boolean }) {
  // The marker is 80% of the memory scale; values beyond the scale remain
  // accurately represented by the numeric label.
  const detail = `${formatBytes(value)}${free ? ' free' : ''} · alarm at ${limit > 0 ? formatBytes(limit) : '—'}`
  const threshold = free ? 50 : 80
  return <KitBox grow gap="xs" className={free ? 'f1-cluster-disk' : 'f1-cluster-memory'}>
    <KitBox direction="column" justify="between" gap="xs" className="f1-cluster-resource-label">
      <Text muted size="xs">{label}</Text>
      <KitBox direction="column" className="f1-cluster-resource-value" gap="xs">
        <Text weight="semibold" tone={alarm ? 'danger' : undefined}>{formatBytes(value)}{free ? ' free' : ''}</Text>
        <Text muted size="xs">alarm at {limit > 0 ? formatBytes(limit) : '—'}</Text>
      </KitBox>
    </KitBox>
    {limit > 0 && <KitBox gap="xs">
      <KitBox className={'f1-depth-meter d-thin-bar' + (alarm ? ' alarm' : '')}>
        <Progress label={label + ': ' + detail} labelHidden value={Math.max(0, Math.min(100, value / limit * threshold))}/>
        <KitBox className="f1-depth-tick"><Progress label={label + ' alarm threshold'} labelHidden value={threshold}/></KitBox>
      </KitBox>
      {!free && <KitBox direction="row" justify="between" className="f1-cluster-scale"><Text muted size="xs">{Math.round(value / limit * 100)}% of alarm</Text><Text muted size="xs">alarm</Text></KitBox>}
    </KitBox>}
  </KitBox>
}

export function ClusterView({ data, failed }: { data: ClusterData | null; failed?: boolean }) {
  if (!data) return failed ? null : <Skeleton shape="block" label="Loading cluster"/>
  return <KitBox className="f1-cluster-view" gap="sm">
    <KitBox className="f1-panel" gap="none">
      <SectionHeader title="Cluster nodes" aside={data.nodes.length === 1 ? 'Single node' : `${data.nodes.length} nodes`}/>
      {!data.nodes.length && <Text muted>No nodes.</Text>}
      {data.nodes.map(n => <KitBox className="d-cluster-node" gap="sm">
        <KitBox direction="row" align="center" gap="sm">
          <KitBox className={'d-cluster-dot d-chart-tone-' + (n.running ? 'success' : 'danger')}/>
          <KitBox grow direction="row" align="center" gap="xs" wrap><Text weight="semibold" truncate>{n.name}</Text><Badge tone={n.running ? 'success' : 'danger'}>{n.running ? 'Running' : 'Down'}</Badge></KitBox>
          <Text muted size="xs">Uptime {uptime(n.uptimeMs)}</Text>
        </KitBox>
        <KitBox gap="md" className="f1-cluster-resources">
          <ResourceBar label="Memory" value={n.memUsed} limit={n.memLimit} alarm={n.memAlarm}/>
          <ResourceBar label="Disk" value={n.diskFree} limit={n.diskLimit} alarm={n.diskAlarm} free/>
        </KitBox>
        <KitBox direction="row" align="center" wrap gap="xs" className="f1-cluster-processes">
          <KitBox grow><Text muted size="xs">Erlang processes</Text></KitBox>
          <Text weight="semibold">{n.procTotal > 0 || n.procUsed > 0 ? formatInt(n.procUsed) : '—'}</Text>
          {n.procTotal > 0 && <Text muted size="xs">of {formatInt(n.procTotal)}</Text>}
        </KitBox>
        {n.partitions.length > 0 && <Text tone="danger" size="xs">Network partition: {n.partitions.join(', ')}</Text>}
      </KitBox>)}
    </KitBox>
    <KitBox className="f1-panel" gap="none">
      <SectionHeader title="Queues by node" aside="Configured copies"/>
      {data.nodes.map(n => <ListRow title={n.name} meta={`${n.classicQueues} classic · ${n.leaders} quorum leaders · ${n.replicas} replicas`} trailing={<KitBox className="f1-cluster-total" gap="none"><Text weight="semibold">{formatInt(n.classicQueues + n.leaders + n.replicas)}</Text><Text muted size="xs">total</Text></KitBox>}/>)}
    </KitBox>
    <KitBox className="f1-panel" gap="xs"><SectionHeader title="Warnings"/>
      {data.warnings.length ? data.warnings.map(w => <Text tone="danger" size="xs">{w}</Text>) : <KitBox className="f1-cluster-empty" direction="row" align="center" gap="md">
        <KitBox className="f1-cluster-ok"><Text tone="success" weight="semibold">✓</Text></KitBox>
        <KitBox gap="xs"><Text weight="semibold">No warnings</Text><Text muted size="xs">No warnings reported by the cluster.</Text></KitBox>
      </KitBox>}
    </KitBox>
    <Links cluster={data}/>
  </KitBox>
}
