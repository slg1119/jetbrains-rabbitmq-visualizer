// Admin tab: vhosts, users, permissions, policies, feature flags and node info from `rmq.admin`.
// Read only: nothing here creates, edits or deletes.
import { atom, read, set, update, plugin, Stack, Text, Tabs, Tab, Table, KeyValue, Callout, Heading, Skeleton, type TableSort } from 'orca'
import { ADMIN_SECTIONS, type AdminResult, type AdminSection } from '../protocol-admin'

const section = atom<AdminSection>('adminSection', 'vhosts', { persist: 'plugin' })
const results = atom<Partial<Record<AdminSection, AdminResult>>>('adminResults', {})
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
  const result = await plugin.request('rmq.admin', { section: which })
  update(results, all => ({ ...all, [which]: result }))
  if (mine === generation) set(problem, '')
}

function pick(next: string) {
  const s = next as AdminSection
  set(section, s)
  set(sort, { column: s === 'permissions' ? 'user' : 'name', direction: 'asc' })
  set(problem, '')
  loadAdmin(s).catch(e => set(problem, e instanceof Error ? e.message : String(e)))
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
  return table(LABELS[which], COLUMNS[which], which === 'policies' ? 'No policies.' : 'Nothing to show.')
}

export function AdminView() {
  const which = read(section)
  return <Stack gap="md">
    <Text muted size="xs">Read only. Create, edit and delete these in the RabbitMQ Management UI.</Text>
    {read(problem) ? <Callout tone="danger">{read(problem)}</Callout> : null}
    <Tabs label="Admin sections" value={which} onChange={pick}>
      {ADMIN_SECTIONS.map(s => <Tab value={s} label={LABELS[s]}>{s === which ? <Section which={s}/> : null}</Tab>)}
    </Tabs>
  </Stack>
}
