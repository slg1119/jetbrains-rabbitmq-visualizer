// Topology tab: the routing tree and dead-letter chains, built from `rmq.topology`. Read only.
import { atom, read, set, plugin, Stack, Row, Text, Input, Switch, RadioGroup, Tree, Callout, Badge, Button, Skeleton } from 'orca'
import { routingTree, deadLetterTree, exchangeLabel, MAX_TREE_ITEMS, type Topology, type Target, type TopoTree } from '../topology-model'

type View = 'routing' | 'dlx'
const view = atom<View>('topologyView', 'routing', { persist: 'plugin' })
const showDefault = atom('topologyShowDefault', false, { persist: 'plugin' })
const filter = atom('topologyFilter', '', { persist: 'plugin' })
const data = atom<Topology | null>('topologyData', null)
/** Open items per view, kept here so a refresh or a view switch does not collapse the tree. */
const open = atom<Record<View, string[]>>('topologyOpen', { routing: [], dlx: [] })
const picked = atom<string | null>('topologyPicked', null)

/** Check scenarios only (CheckSeed.expandTopology): open every item of both views on the first load. */
let expandOnLoad = false
export function expandTopologyOnLoad() { expandOnLoad = true }

/** Called by the panel's refresh while the Topology tab shows. */
export async function loadTopology(): Promise<void> {
  const first = read(data) === null
  const t = await plugin.request('rmq.topology', {})
  set(data, t)
  if (first && expandOnLoad) { set(open, { routing: build(t, 'routing', read(filter)).parents, dlx: build(t, 'dlx', read(filter)).parents }); return }
  // A filter kept from an earlier session opens what it matches on the first load.
  const v = read(view), term = read(filter)
  if (first && term.trim() && !read(open)[v].length) set(open, { ...read(open), [v]: build(t, v, term).parents })
}

function build(t: Topology, v: View, term: string): TopoTree & { loaded?: { name: string; messages: number }[]; chains?: number } {
  return v === 'routing' ? routingTree(t, { filter: term, showDefault: read(showDefault) }) : deadLetterTree(t, { filter: term })
}

export function TopologyView({ onOpen, failed }: { onOpen: (target: Target) => void; failed?: boolean }) {
  const t = read(data)
  if (!t) return failed ? null : <Skeleton shape="block" label="Loading topology"/>
  const v = read(view), term = read(filter)
  const tree = build(t, v, term)
  const target = read(picked) ? tree.targets[read(picked)!] : undefined
  const setFilter = (next: string) => {
    set(filter, next)
    // A filter opens everything it left; clearing it collapses again.
    set(open, { ...read(open), [v]: next.trim() ? build(t, v, next).parents : [] })
  }
  const toggle = ({ key, expanded }: { key: string; expanded: boolean }) => {
    const keys = read(open)[v].filter(k => k !== key)
    set(open, { ...read(open), [v]: expanded ? [...keys, key] : keys })
  }
  const dlqs = t.queues.filter(q => q.dlx !== null).length
  const summary = v === 'routing'
    ? `${t.exchanges.length} exchanges · ${t.bindings.filter(b => b.source !== '').length} bindings · ${t.queues.length} queues${t.vhost ? ` · vhost ${t.vhost}` : ''}`
    : `${dlqs} of ${t.queues.length} queues dead-letter${t.vhost ? ` · vhost ${t.vhost}` : ''}; queues without a DLX are hidden`
  return <Stack gap="md">
    <RadioGroup label="Topology view" orientation="horizontal" value={v} options={[
      { value: 'routing', label: 'Routing tree' }, { value: 'dlx', label: 'Dead-letter chains' }
    ]} onChange={next => { set(view, next as View); set(picked, null) }}/>
    <Input label="Filter by name" type="search" placeholder="Exchange, routing key or queue" value={term} onChange={setFilter}/>
    {v === 'routing' ? <Switch label="Show default exchange" checked={read(showDefault)} onChange={on => { set(showDefault, on); set(picked, null) }}/> : null}
    <Text muted size="xs">{summary}</Text>
    {v === 'dlx' && tree.loaded?.length ? <Callout tone="warning" title={`${tree.loaded.length} DLQ${tree.loaded.length === 1 ? '' : 's'} with messages`}>
      <Stack gap="xs">{tree.loaded.slice(0, 8).map(q => <Row justify="between"><Text truncate>{q.name}</Text><Badge tone="warning">{String(q.messages)}</Badge></Row>)}</Stack>
      {tree.loaded.length > 8 ? <Text muted size="xs">and {tree.loaded.length - 8} more</Text> : null}
    </Callout> : null}
    {tree.truncated ? <Text tone="warning" size="xs">Showing the first {MAX_TREE_ITEMS} items; narrow it with the filter.</Text> : null}
    {tree.items.length
      ? <Tree label={v === 'routing' ? 'Routing tree' : 'Dead-letter chains'} items={tree.items} expanded={read(open)[v]} onToggle={toggle}
          selected={read(picked) ?? undefined} onSelect={({ key }) => set(picked, key)}
          onAction={({ key }) => { const to = tree.targets[key]; if (to) onOpen(to) }} maxHeight="lg"/>
      : <Text muted>{term ? 'Nothing matches the filter.' : v === 'routing' ? 'No exchanges.' : 'No queue has a dead-letter exchange.'}</Text>}
    {target
      ? <Row wrap gap="sm"><Button size="sm" variant="outline" icon="open-external" onPress={() => onOpen(target)}>{`Open ${target.kind} ${target.kind === 'exchange' ? exchangeLabel(target.name) : target.name}`}</Button></Row>
      : <Text muted size="xs">Select a queue or exchange to open its details (Enter opens it directly).</Text>}
  </Stack>
}
