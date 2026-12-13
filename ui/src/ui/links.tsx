import { atom, plugin, read, RelativeTime, set, Skeleton, Text, type Atom } from 'orca'
import type { ClusterView } from '../cluster-model'
import { plural } from '../model'
import { linkText, type FederationRow, type LinksResult, type ShovelRow } from '../protocol-links'
import { Badge, KitBox, ListRow, SectionHeader, type KitTone } from './kit'

// Each Cluster refresh delivers a new snapshot. Keep its request and result together
// so re-renders don't refetch and a late reply can't update a newer snapshot.
type Status = LinksResult | string | null
const byCluster = new WeakMap<ClusterView, Atom<Status>>()

function linksFor(cluster: ClusterView) {
  const existing = byCluster.get(cluster)
  if (existing) return read(existing)
  const status = atom<Status>(null)
  byCluster.set(cluster, status)
  void Promise.resolve().then(() => plugin.request('rmq.links', {})).then(
    result => set(status, result),
    error => set(status, linkText(error instanceof Error ? error.message : error))
  )
  return read(status)
}

function summary({ shovels, federation }: LinksResult) {
  const parts: string[] = []
  if (shovels.available) {
    const counts = new Map([['running', 0], ['starting', 0], ['terminated', 0]])
    for (const { state } of shovels.rows) counts.set(state, (counts.get(state) ?? 0) + 1)
    const states = [...counts].filter(([, count]) => count > 0)
    parts.push(states.map(([state, count], i) => `${i ? count : plural(count, 'shovel')} ${state}`).join(', ') || '0 shovels')
  }
  if (federation.available) parts.push(plural(federation.rows.length, 'federation link'))
  return parts.join(' · ') || undefined
}

function tone(state: string): KitTone {
  if (state === 'running') return 'success'
  if (state === 'starting') return 'warning'
  if (state === 'terminated' || state === 'error') return 'danger'
  return 'neutral'
}

function LinkRow({ row }: { row: ShovelRow | FederationRow }) {
  const shovel = 'name' in row
  const state = shovel ? row.state : row.status
  const color = tone(state)
  const name = shovel ? row.name : row.upstream
  const route = shovel ? `${row.source || '—'} → ${row.destination || '—'}` : `${row.upstream} → ${row.target}`
  const reason = shovel ? row.reason : row.error
  const detail = [row.type, row.vhost, !shovel && row.uri].filter(Boolean).join(' · ')
  // RabbitMQ may send a local timestamp with a space and a single-digit hour.
  const at = row.timestamp ? Date.parse(row.timestamp.replace(/ (\d{1,2}):/, (_, hour) => `T${hour.padStart(2, '0')}:`)) : NaN
  return <KitBox className="h-link" gap="none">
    <ListRow title={name} meta={route} tooltip={detail}
      badges={<Badge tone={color}>{state}</Badge>}
      trailing={<KitBox align="end" gap="none">
        {row.node && <Text size="xs" muted>{row.node}</Text>}
        {Number.isFinite(at) && <RelativeTime at={at} format="short" muted/>}
      </KitBox>}/>
    {reason && color === 'danger' && <Text tone="danger" size="xs">{reason}</Text>}
  </KitBox>
}

function Group({ title, pluginName, group }: {
  title: string; pluginName: string; group: LinksResult['shovels'] | LinksResult['federation']
}) {
  return <KitBox className="h-link-group" gap="none">
    <Text weight="semibold" size="sm">{title}</Text>
    {!group.available ? <Text muted size="xs">{`${pluginName} plugin is not enabled on this broker.`}</Text>
      : !group.rows.length ? <Text muted size="xs">{`No ${title.toLowerCase()}.`}</Text>
      : group.rows.map(row => <LinkRow row={row}/>)}
  </KitBox>
}

export function Links({ cluster }: { cluster: ClusterView }) {
  const status = linksFor(cluster)
  return <KitBox className="f1-panel h-links" gap="sm">
    <SectionHeader title="Shovels &amp; federation" aside={status && typeof status !== 'string' ? summary(status) : undefined}/>
    {status === null ? <Skeleton shape="block" label="Loading shovels and federation links"/>
      : typeof status === 'string' ? <Text tone="danger" size="xs">Could not load shovels and federation links. {status}</Text>
      : <>
        <Group title="Shovels" pluginName="Shovel" group={status.shovels}/>
        <Group title="Federation links" pluginName="Federation" group={status.federation}/>
      </>}
  </KitBox>
}
