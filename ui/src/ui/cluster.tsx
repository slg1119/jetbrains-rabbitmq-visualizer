// Read-only cluster health, refreshed by the panel's normal tick.
import { Text, Progress, Skeleton, Stack } from 'orca'
import { formatBytes, formatInt } from '../model'
import type { ClusterView as ClusterData } from '../cluster-model'
import { KitBox, ListRow, SectionHeader } from './kit'

function uptime(ms: number) {
  const minutes = Math.floor(ms / 60000)
  const days = Math.floor(minutes / 1440)
  const hours = Math.floor(minutes / 60) % 24
  return ms <= 0 ? '—' : days ? `${days}d ${hours}h` : hours ? `${hours}h ${minutes % 60}m` : `${minutes}m`
}

function ResourceBar({ label, value, limit, alarm, free = false }: { label: string; value: number; limit: number; alarm: boolean; free?: boolean }) {
  // The marker is halfway along the scale (twice the alarm threshold).
  // Values over the visible scale still appear accurately in the label.
  const detail = `${formatBytes(value)}${free ? ' free' : ''} · alarm at ${limit > 0 ? formatBytes(limit) : '—'}`
  return <KitBox grow gap="xs">
    <Text muted size="xs">{label}</Text>
    <Text size="xs" tone={alarm ? 'danger' : undefined}>{detail}</Text>
    {limit > 0 && <KitBox className={'d-thin-bar d-cluster-bar' + (alarm ? ' alarm' : '')}>
      <Progress label={label + ': ' + detail} labelHidden value={Math.max(0, Math.min(100, value / limit * 50))}/>
    </KitBox>}
  </KitBox>
}

export function ClusterView({ data, failed }: { data: ClusterData | null; failed?: boolean }) {
  if (!data) return failed ? null : <Skeleton shape="block" label="Loading cluster"/>
  return <Stack gap="lg">
    <KitBox gap="none">
      <SectionHeader title="Cluster nodes" aside={data.nodes.length === 1 ? 'Single node' : `${data.nodes.length} nodes`}/>
      {!data.nodes.length && <Text muted>No nodes.</Text>}
      {data.nodes.map(n => <KitBox className="d-cluster-node" gap="sm">
        <KitBox direction="row" align="center" gap="sm">
          <KitBox className={'d-cluster-dot d-chart-tone-' + (n.running ? 'success' : 'danger')}/>
          <KitBox grow gap="none"><Text weight="medium" truncate>{n.name}</Text><Text muted size="xs">{n.running ? 'Running' : 'Down'} · Uptime {uptime(n.uptimeMs)}</Text></KitBox>
        </KitBox>
        <KitBox columns={2} gap="md">
          <ResourceBar label="Memory" value={n.memUsed} limit={n.memLimit} alarm={n.memAlarm}/>
          <ResourceBar label="Disk" value={n.diskFree} limit={n.diskLimit} alarm={n.diskAlarm} free/>
        </KitBox>
        <Text muted size="xs">Erlang processes: {n.procTotal > 0 ? `${formatInt(n.procUsed)} / ${formatInt(n.procTotal)}` : n.procUsed > 0 ? formatInt(n.procUsed) : '—'}</Text>
        {n.partitions.length > 0 && <Text tone="danger" size="xs">Network partition: {n.partitions.join(', ')}</Text>}
      </KitBox>)}
    </KitBox>
    <KitBox gap="none">
      <SectionHeader title="Queues by node" aside="Configured copies"/>
      {data.nodes.map(n => <ListRow title={n.name} meta={`${n.classicQueues} classic · ${n.leaders} quorum leaders · ${n.replicas} replicas`} trailing={<Text weight="semibold">{formatInt(n.classicQueues + n.leaders + n.replicas)}</Text>}/>)}
    </KitBox>
    {data.warnings.length > 0 && <KitBox gap="xs"><SectionHeader title="Warnings"/>{data.warnings.map(w => <Text tone="danger" size="xs">{w}</Text>)}</KitBox>}
  </Stack>
}
