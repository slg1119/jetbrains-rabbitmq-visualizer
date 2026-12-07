// Admin tab: vhosts, users, permissions, policies, feature flags and node info from `rmq.admin`.
// Read only: nothing here creates, edits or deletes.
import { atom, read, set, update, plugin, Stack, Text, Tabs, Tab, Table, KeyValue, Callout, Heading, Skeleton, Switch, settings, Code, type TableSort } from 'orca'
import { Badge, Button, KitBox, ListRow, MenuButton, SectionHeader } from './kit'
import { readOnly } from './actions'
import { ADMIN_SECTIONS, type AdminResult, type AdminSection } from '../protocol-admin'

const section = atom<AdminSection>('adminSection', 'vhosts', { persist: 'plugin' })
const results = atom<Partial<Record<AdminSection, AdminResult>>>('adminResults', {})
const primarySections = ['vhosts', 'users', 'policies'] as const
type McpStatus = { running: boolean; address: string | null; clients: number; allowWrites: boolean }
const mcpStatus = atom<McpStatus | null>(null)
const configOpen = atom(false)
const problem = atom('adminProblem', '')
const sort = atom<TableSort>('adminSort', { column: 'name', direction: 'asc' })

type Column = { key: string; label: string; align?: 'end'; hideBelow?: 'sm' | 'md'; minWidth?: 'xs' | 'sm' | 'md' }
const COLUMNS: Record<Exclude<AdminSection, 'node'>, Column[]> = {
  vhosts: [
    { key: 'name', label: 'Name', minWidth: 'sm' }, { key: 'messages', label: 'Messages', align: 'end' },
    { key: 'ready', label: 'Ready', align: 'end' }, { key: 'unacked', label: 'Unacked', align: 'end' },
    { key: 'tracing', label: 'Tracing', hideBelow: 'md' }, { key: 'defaultQueueType', label: 'Default queue type', hideBelow: 'sm' }
  ],
  users: [{ key: 'name', label: 'Name', minWidth: 'sm' }, { key: 'tags', label: 'Tags' }],
  permissions: [
    { key: 'user', label: 'User', minWidth: 'xs' }, { key: 'vhost', label: 'Vhost' },
    { key: 'configure', label: 'Configure' }, { key: 'write', label: 'Write' }, { key: 'read', label: 'Read' }
  ],
  policies: [
    { key: 'name', label: 'Name', minWidth: 'sm' }, { key: 'vhost', label: 'Vhost', hideBelow: 'sm' },
    { key: 'pattern', label: 'Pattern' }, { key: 'applyTo', label: 'Apply to', hideBelow: 'md' },
    { key: 'priority', label: 'Priority', align: 'end', hideBelow: 'md' }, { key: 'definition', label: 'Definition' }
  ],
  featureFlags: [
    { key: 'name', label: 'Name', minWidth: 'md' }, { key: 'state', label: 'State' },
    { key: 'stability', label: 'Stability', hideBelow: 'sm' }, { key: 'description', label: 'Description', hideBelow: 'md' }
  ]
}
const LABELS: Record<AdminSection, string> = {
  vhosts: 'Vhosts', users: 'Users', permissions: 'Permissions', policies: 'Policies', featureFlags: 'Feature flags', node: 'Node info'
}
const NEEDS: Record<AdminSection, string> = {
  vhosts: 'administrator', users: 'administrator', permissions: 'administrator', policies: 'policymaker or administrator',
  featureFlags: 'administrator', node: 'monitoring or administrator'
}
let generation = 0

/** Loads one section (default: the shown one). The panel's refresh calls it while the Admin tab shows. */
export async function loadAdmin(which: AdminSection = read(section)): Promise<void> {
  const mine = ++generation
  const sections = [...new Set<AdminSection>([...primarySections, which])]
  const [status, ...loaded] = await Promise.all([
    plugin.request('rmq.mcpStatus'),
    ...sections.map(section => plugin.request('rmq.admin', { section }))
  ])
  if (mine !== generation) return
  set(mcpStatus, status)
  update(results, all => ({ ...all, ...Object.fromEntries(loaded.map(r => [r.section, r])) }))
  if (mine === generation) set(problem, '')
}

function pick(next: string) {
  const s = next as AdminSection
  set(section, s)
  set(sort, { column: s === 'permissions' ? 'user' : 'name', direction: 'asc' })
  set(problem, '')
  loadAdmin(s).catch(e => set(problem, e instanceof Error ? e.message : String(e)))
}

function RowForAdmin({ which, count }: { which: typeof primarySections[number]; count: number }) {
  const order = read(sort)
  return <KitBox direction="row" align="center" gap="xs">
    <Text muted size="xs">{count}</Text>
    <MenuButton id={'admin-sort-'+which} icon="more" accessibleLabel={'Sort '+LABELS[which]} items={COLUMNS[which].map(c=>({label:c.label,checked:order.column===c.key,onPress:()=>set(sort,{column:c.key,direction:order.column===c.key&&order.direction==='asc'?'desc':'asc'})}))}/>
  </KitBox>
}

function Section({ which }: { which: AdminSection }) {
  const r = read(results)[which]
  if (!r) return read(problem) ? null : <Skeleton shape="block" label={`Loading ${LABELS[which].toLowerCase()}`}/>
  if (r.denied) {
    return <Callout tone="warning" title="Not available for this user">
      <Text>{LABELS[which]} needs a RabbitMQ user with the {NEEDS[which]} tag. Use such a user in Settings → Plugins → RabbitMQ Visualizer to see it.</Text>
      <Text muted size="xs">{r.denied}</Text>
    </Callout>
  }
  const order = read(sort)
  const rows = [...r.rows].sort((a, b) => {
    const x = a[order.column], y = b[order.column]
    return (typeof x === 'number' && typeof y === 'number' ? x - y : String(x ?? '').localeCompare(String(y ?? ''))) * (order.direction === 'asc' ? 1 : -1)
  })
  const table = (label: string, columns: Column[], empty: string) => <Table label={label}
    columns={columns.map(c => ({ ...c, sortable: true }))}
    rows={rows.map((cells, i) => ({ key: `${i}:${String(cells.name ?? cells.user ?? '')}:${String(cells.vhost ?? '')}`, cells }))}
    sort={order} onSortChange={v => set(sort, v)} emptyText={empty} maxHeight="lg"/>
  if (which === 'node') {
    return <Stack gap="md">
      <KeyValue label="Node" items={r.info ?? []}/>
      <Heading level={2}>Enabled plugins</Heading>
      {table('Enabled plugins', [{ key: 'name', label: 'Plugin', minWidth: 'md' }, { key: 'version', label: 'Version' }], 'No plugins enabled.')}
    </Stack>
  }
  if (which === 'vhosts' || which === 'users' || which === 'policies') return <KitBox gap="none">
    <SectionHeader title={which === 'vhosts' ? 'Virtual hosts' : LABELS[which]} aside={<RowForAdmin which={which} count={rows.length}/>}/>
    {rows.length ? rows.map(row => <ListRow title={String(row.name ?? '')}
      badges={which === 'users' ? String(row.tags === '(none)' ? '' : row.tags ?? '').split(/[, ]+/).filter(Boolean).map(tag=><Badge>{tag}</Badge>) : undefined}
      meta={which === 'vhosts' ? [`${row.ready ?? 0} ready`, `${row.unacked ?? 0} unacked`, row.defaultQueueType, row.tracing ? 'tracing' : ''].filter(Boolean).join(' · ') : which === 'policies' ? <KitBox className="d-policy-code"><Code>{String(row.pattern ?? '')}</Code><Code>{String(row.definition ?? '')}</Code></KitBox> : undefined}
      trailing={which === 'vhosts' ? <Stack gap="none"><Text>{Number(row.messages ?? 0).toLocaleString()}</Text><Text muted size="xs">messages</Text></Stack> : which === 'policies' ? <Text muted size="xs">{[row.vhost, row.applyTo, `priority ${row.priority ?? 0}`].filter(Boolean).join(' · ')}</Text> : undefined}/>) : <Text muted size="xs">{which === 'policies' ? 'No policies.' : 'Nothing to show.'}</Text>}
  </KitBox>
  return table(LABELS[which], COLUMNS[which], 'Nothing to show.')
}

export function AdminView({ profileReadOnly }: { profileReadOnly?: boolean } = {}) {
  const which = read(section)
  const status = read(mcpStatus)
  const config = status?.address ? JSON.stringify({ mcpServers: { rabbitmq: { url: status.address } } }, null, 2) : ''
  const changeSetting = async (key: "readOnly" | "mcpAllowWrites", value: boolean) => {
    try {
      await settings.set(key, value)
      await loadAdmin()
    } catch (e) { set(problem, String(e)) }
  }
  const copy = async () => {
    try {
      if (typeof navigator !== 'undefined' && navigator.clipboard) { await navigator.clipboard.writeText(config); return }
    } catch { /* Select the snippet when clipboard access is unavailable. */ }
    if (typeof document !== 'undefined') {
      const code = document.querySelector('.d-mcp-config pre')
      const selection = document.getSelection()
      if (code && selection) { const range = document.createRange(); range.selectNodeContents(code); selection.removeAllRanges(); selection.addRange(range) }
    }
  }
  return <Stack gap="md">
    <KitBox className="d-admin-settings" gap="sm">
      <SectionHeader title="This panel"/>
      <KitBox className="d-admin-setting" gap="xs"><Switch label="Read-only mode" checked={read(readOnly)} disabled={profileReadOnly} onChange={v=>void changeSetting('readOnly',v)}/><Text muted size="xs">{profileReadOnly ? 'Managed by the active profile' : 'Hides Publish, Purge and Redrive'}</Text></KitBox>
      <ListRow title="MCP server" badges={<Badge tone={status?.running?'success':'neutral'}>{status?.running?'Running':status?'Stopped':'Checking…'}</Badge>} meta={status?.address ? `${status.address} · ${status.clients} clients connected` : 'No listening address'} trailing={<Button disabled={!config} onPress={()=>set(configOpen,!read(configOpen))}>Copy config</Button>}/>
      {read(configOpen) && config ? <KitBox className="d-mcp-config"><Code block>{config}</Code><Button onPress={copy}>Copy</Button></KitBox> : null}
      <KitBox className="d-admin-setting" gap="xs"><Switch label="Allow MCP writes" checked={status?.allowWrites ?? false} disabled={!status} onChange={v=>void changeSetting('mcpAllowWrites',v)}/><Text muted size="xs">{status?.allowWrites ? 'On: agents can publish and redrive when read-only mode is off' : 'Off: agents can read, but not publish or redrive'}</Text></KitBox>
    </KitBox>
    {read(problem) ? <Callout tone="danger">{read(problem)}</Callout> : null}
    {primarySections.map(s=><Section which={s}/>)}
    <Text muted size="xs">Read only. Create, edit and delete these in the RabbitMQ Management UI.</Text>
    <Tabs label="Admin sections" value={which} onChange={pick}>
      {ADMIN_SECTIONS.map(s => <Tab value={s} label={LABELS[s]}>{s === which && !primarySections.some(p=>p===s) ? <Section which={s}/> : null}</Tab>)}
    </Tabs>
  </Stack>
}
