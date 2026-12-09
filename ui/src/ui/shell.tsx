import * as orca from 'orca'
import { Tabs, Text, Stack, IconButton, RelativeTime, Link, shell, type OrcaNode } from 'orca'
import { KitBox, MenuButton } from './kit'
import { ProfileHeader, ProfileNotice, pinProfile } from './profiles'
import { isBusy } from './common'
import type { Capabilities } from '../broker/provider'
import { hostOf, type Snapshot } from '../model'

export const VIEWS = ['overview', 'flow', 'queues', 'exchanges', 'topology', 'connections', 'channels', 'admin', 'cluster'] as const
const viewCapabilities: Partial<Record<string, keyof Capabilities>> = {
  flow: 'flow', topology: 'topology', exchanges: 'exchanges',
  connections: 'connections', channels: 'connections', cluster: 'cluster', admin: 'admin'
}
export function viewAvailable(snapshot: Snapshot, view: string) {
  const capability = viewCapabilities[view]
  return !capability || snapshot.capabilities?.[capability] !== false
}
const overflow = ['connections', 'channels', 'admin', 'cluster'] as const
type OverflowTab = typeof overflow[number]
type TabsProps = Parameters<typeof Tabs>[0]
const FrameTabs = (orca as unknown as { ShellTabs?: (props: TabsProps & { overflow: readonly string[]; more: OrcaNode }) => OrcaNode }).ShellTabs
export function ShellTabs({ overflowTabs, children, ...props }: TabsProps & { overflowTabs: Partial<Record<OverflowTab, OrcaNode>> }) {
  const visible = Array.isArray(children) ? children : [children]
  const available = overflow.filter(v => !!overflowTabs[v])
  const tabs = [...visible, ...available.map(v => overflowTabs[v])].filter(Boolean)
  return FrameTabs
    ? <FrameTabs {...props} overflow={available} more={null}>{tabs}</FrameTabs>
    : <Tabs {...props}>{tabs}</Tabs>
}

export function ShellHeader({ snapshot: s, interval, onInterval, busy, refresh, onProfileChanged, url, onProfiles, onConnection }: {
  snapshot: Snapshot; interval: string; onInterval: (v: string) => void; busy: boolean; refresh: () => unknown; onProfileChanged: () => void; url: string; onProfiles: () => void; onConnection: () => void
}) {
  const status = s.status === 'idle' ? 'Loading' : s.status === 'error' ? 'Down' : s.level === 'ok' ? 'OK' : s.level === 'danger' ? 'Critical' : 'Warning'
  const tone = s.status === 'idle' ? 'neutral' : s.status === 'error' ? 'danger' : s.level === 'ok' ? 'success' : s.level
  const profile = s.profile as (Snapshot['profile'] & { region?: string }) | undefined
  const region = profile?.region || profile?.vhost
  const name = s.broker === 'sqs' ? ['Amazon SQS', region].filter(Boolean).join(' · ') : s.cluster ?? s.nodes[0]?.name ?? (s.status === 'ok' ? hostOf(s.url) : 'RabbitMQ')
  return <Stack gap="xs">
    <KitBox className="d-shell-header" direction="row" align="center" gap="sm">
      <KitBox className={'d-broker d-chart-tone-' + tone} direction="row" align="center" grow gap="sm">
        <KitBox className="d-broker-status"><Text size="xs">{status}</Text></KitBox>
        <Text weight="semibold" truncate>{name}</Text>{s.version && <Text muted size="xs">{s.version}</Text>}
      </KitBox>
      <ProfileHeader snapshot={s} onChanged={onProfileChanged} onManage={onProfiles}/>
      <IconButton icon="refresh" label="Refresh now" disabled={busy} onPress={refresh}/>
      <MenuButton id="panel-settings" label="⋯" items={[
        ...['2', '5', '10', '30', '60', '0'].map(v => ({ label: v === '0' ? 'Auto refresh off' : `Every ${v} s`, checked: interval === v, onPress: () => onInterval(v) })),
        ...(s.broker === 'sqs' ? [] : [{ label: 'Connection settings', onPress: onConnection }]),
        { label: 'Pin profile', checked: s.profile?.pinned === true, disabled: isBusy('profile:activate'), onPress: () => pinProfile(s.profile?.pinned !== true, onProfileChanged) },
        ...(s.broker === 'sqs' ? [] : [{ label: 'Open Management UI', onPress: () => shell.openExternal(url) }])
      ]}/>
    </KitBox>
    <ProfileNotice snapshot={s}/>
  </Stack>
}

export function ShellFooter({ interval, pinned, url, updated }: { interval: string; pinned: boolean; url?: string; updated: number }) {
  return <KitBox className="d-shell-footer" direction="row" align="center" wrap gap="xs">
    <KitBox className="d-footer-item" direction="row"><Text muted size="xs">{interval === '0' ? 'Auto refresh off' : `Every ${interval} s`}</Text></KitBox>
    <KitBox className="d-footer-item" direction="row" gap="xs"><Text muted size="xs">{pinned ? 'Profile pinned' : 'Profile not pinned'}</Text></KitBox>
    {url && <KitBox className="d-footer-item" direction="row" gap="xs"><Link href={url}>Management UI ↗</Link></KitBox>}
    {updated > 0 ? <KitBox className="d-footer-item d-footer-updated" direction="row" gap="xs"><Text muted size="xs">Updated</Text><RelativeTime at={updated} muted/></KitBox> : null}
  </KitBox>
}
