// Topology tab: the routing tree and dead-letter chains, built from `rmq.topology`. Read only.
import { atom, read, set, plugin, Stack, Row, Text, Input, Switch, Collapsible, Callout, Button, Skeleton, IconButton } from 'orca'
import { routingTree, deadLetterTree, MAX_TREE_ITEMS, type Topology, type Target, type TopoTree, type TopoItem, indexTopology } from '../topology-model'

import { ActionRow, Badge, ChipGroup, KitBox, SectionHeader } from './kit'

import type { Snapshot } from '../model'
import { queueThreshold } from './overview-model'

type View = 'routing' | 'dlx'
const view = atom<View>('topologyView', 'routing', { persist: 'plugin' })
const showDefault = atom('topologyShowDefault', false, { persist: 'plugin' })
const optionsOpen = atom(false)
const filter = atom('topologyFilter', '', { persist: 'plugin' })
const data = atom<Topology | null>('topologyData', null)
export function resetTopologyData() { set(data, null) }
export function topologyNeedsRefresh() { const t = read(data); return !t || Date.now()-t.fetchedAt > 60_000 }
export function bindingCount(vhost: string, name: string) {
  const t = read(data)
  if (!t || !t.exchanges.some(e => e.vhost===vhost && e.name===name)) return undefined
  return t.bindings.filter(b => b.vhost===vhost && b.source===name).length
}
/** Open items per view, kept here so a refresh or a view switch does not collapse the tree. */
const open = atom<Record<View, string[]>>('topologyOpen', { routing: [], dlx: [] })


/** Check scenarios only (CheckSeed.expandTopology): open every item of both views on the first load. */
export function expandTopologyOnLoad() { /* Both views now start expanded. */ }

/** Called by the panel's refresh while the Topology tab shows. */
export async function loadTopology(accept = () => true): Promise<void> {
  const first = read(data) === null
  const t = await plugin.request('rmq.topology', {})
  if (!accept()) return
  set(data, t)
  if (first) { set(open, { routing: build(t, 'routing', read(filter)).parents, dlx: build(t, 'dlx', read(filter)).parents }); return }
}

function build(t: Topology, v: View, term: string): TopoTree & { loaded?: { name: string; messages: number }[]; chains?: number } {
  return v === 'routing' ? routingTree(t, { filter: term, showDefault: read(showDefault) }) : deadLetterTree(t, { filter: term })
}

function paths(item: TopoItem): TopoItem[][] {
  return item.children?.length ? item.children.flatMap(child => paths(child).map(path => [item, ...path])) : [[item]]
}

export function TopologyView({ onOpen, failed, snapshot }: { onOpen: (target: Target) => void; failed?: boolean; snapshot?: Snapshot }) {
  const t = read(data)
  if (!t) return failed ? null : <Skeleton shape="block" label="Loading topology"/>
  const v = read(view), term = read(filter)
  const routing = build(t, 'routing', term)
  const dead = deadLetterTree(t, { filter: term })
  const allDead = term.trim() ? deadLetterTree(t) : dead
  const multi = new Set(t.exchanges.map(e => e.vhost)).size > 1
  const multiQueues = new Set(t.queues.map(q => q.vhost)).size > 1
  const cycle = allDead.items.flatMap(paths).find(path => path.some(item => item.icon === 'refresh'))
  const ix = indexTopology(t)
  const setFilter = (next: string) => {
    set(filter, next)
    set(open, { routing: build(t, 'routing', next).parents, dlx: build(t, 'dlx', next).parents })
  }
  const toggle = (key: string) => {
    const keys = read(open).routing
    set(open, { ...read(open), routing: keys.includes(key) ? keys.filter(k => k !== key) : [...keys, key] })
  }
  const link = (item: TopoItem, tree: TopoTree, label = item.label, className = 'd-topo-link') => {
    const target = tree.targets[item.key]
    return <KitBox className={className} direction="row">{target
      ? <Button variant="ghost" tone={className.endsWith("-danger") ? "danger" : className.endsWith("-cycle") ? "warning" : "neutral"} tooltip={item.description} onPress={() => onOpen(target)}>{label}</Button>
      : <Text muted size="xs">{label}{item.description ? ` · ${item.description}` : ''}</Text>}</KitBox>
  }
  const chainDepth = (path: TopoItem[]) => {
    const target = dead.targets[path[path.length - 1].key]
    return target?.kind === 'queue' ? ix.queue(target.vhost, target.name)?.messages ?? 0 : 0
  }
  return <KitBox className="d-topology-screen" gap="md">
    <Row wrap justify="between" align="center">
      <KitBox className="d-topology-segment"><ChipGroup value={v} options={[{ value: 'routing', label: 'Routing' }, { value: 'dlx', label: 'Dead letters' }]} onChange={next => set(view, next)}/></KitBox>
      <Text muted size="xs">{t.exchanges.length} exchanges · {t.queues.length} queues</Text>
    </Row>
    {cycle && <KitBox className="d-topo-cycle"><ActionRow tone="warning" title="Dead-letter cycle"
      detail={`${cycle.map(item => item.label.replace(/^→ /, '')).join(' → ')} · routes back to an earlier queue.`}
      action={{ label: 'Show', onPress: () => { set(view, 'dlx'); setFilter(cycle[0].label); set(optionsOpen,true) } }}/></KitBox>}
    <KitBox className="d-topo-options"><Collapsible title="Filter and options" open={read(optionsOpen)} onChange={value => set(optionsOpen,value)}><Stack gap="xs">
    <Input label="Filter by name" labelHidden type="search" placeholder="Exchange, routing key or queue" value={term} onChange={setFilter}/>
    {v === 'routing' && <Switch label="Show default exchange" checked={read(showDefault)} onChange={on => {
      set(showDefault, on)
      set(open, { ...read(open), routing: build(t, 'routing', term).parents })
    }}/>}
    <Text muted size="xs">{v === 'routing' ? `${t.bindings.filter(b => b.source !== '').length} bindings` : `${dead.chains} of ${t.queues.length} queues dead-letter; queues without a DLX are hidden`}{t.vhost ? ` · vhost ${t.vhost}` : ''}</Text>
    </Stack></Collapsible></KitBox>
    {v === 'routing' && <KitBox className="f1-panel f1-routing" gap="none">
      <SectionHeader title="Routing" aside="routing key → queue"/>
      {routing.truncated && <Text tone="warning" size="xs">Showing the first {MAX_TREE_ITEMS} items; narrow it with the filter.</Text>}
      {routing.items.length ? routing.items.map(item => {
        const target = routing.targets[item.key]
        const exchange = ix.exchange(target.vhost, target.name)
        const expanded = read(open).routing.includes(item.key)
        const count = ix.from(target.vhost, target.name).length
        return <KitBox className="d-topo-exchange" gap="xs">
          <Row align="center" gap="xs">
            {item.children?.length ? <IconButton size="sm" icon={expanded ? 'expand' : 'next'} label={`${expanded ? 'Collapse' : 'Expand'} ${item.label}`} onPress={() => toggle(item.key)}/> : null}
            {link(item, routing)}
            <KitBox className={`d-topo-type d-topo-type-${exchange?.type ?? 'direct'}`}><Badge tone={exchange?.type === 'fanout' ? 'success' : 'accent'}>{exchange?.type ?? 'direct'}</Badge></KitBox>
            <KitBox grow/>
            <Text muted size="xs">{count} {count === 1 ? 'binding' : 'bindings'}{target.name === '' && !read(showDefault) ? ' hidden' : ''}</Text>
          </Row>
          {(multi || exchange?.internal) && <Text muted size="xs">{target.vhost}{exchange?.internal ? ' · internal' : ''}</Text>}
          {expanded && item.children?.length ? <KitBox className="d-topo-bindings" gap="none">{item.children.map(key => key.children?.map(dest => <KitBox className="d-topo-binding" direction="row" align="center" gap="xs" wrap>
            {key.label !== "(any routing key)" && <KitBox className="d-topo-key"><Text muted size="xs">{key.label}</Text></KitBox>}<Text muted>→</Text>{link(dest, routing, dest.label, snapshot?.queues.some(q => { const target = routing.targets[dest.key]; return target?.kind==='queue' && q.vhost===target.vhost && q.name===target.name && queueThreshold(snapshot,q)!=null }) ? 'd-topo-link d-topo-warning' : 'd-topo-link')}
          </KitBox>) ?? <Text muted size="xs">{key.label} · {key.description}</Text>)}</KitBox> : null}
        </KitBox>
      }) : <Text muted>{term ? 'Nothing matches the filter.' : 'No exchanges.'}</Text>}
    </KitBox>}
    {v === 'dlx' && dead.loaded.length ? <Callout tone="warning" title={`${dead.loaded.length} DLQ${dead.loaded.length === 1 ? '' : 's'} with messages`}>
      <Stack gap="xs">{dead.loaded.slice(0, 8).map(q => <Row justify="between"><Text truncate>{q.name}</Text><Badge tone="warning">{String(q.messages)}</Badge></Row>)}</Stack>
      {dead.loaded.length > 8 ? <Text muted size="xs">and {dead.loaded.length - 8} more</Text> : null}
    </Callout> : null}
    <KitBox className="f1-panel f1-dead-chains" gap="none">
      <SectionHeader title="Dead-letter chains" aside={String(dead.chains)}/>
      {dead.truncated && <Text tone="warning" size="xs">Showing the first {MAX_TREE_ITEMS} items; narrow it with the filter.</Text>}
      {dead.items.length ? dead.items.flatMap(paths).sort((a,b) => chainDepth(b)-chainDepth(a)).map(path => <KitBox className={`d-topo-chain${chainDepth(path) > 0 ? " loaded" : ""}`} direction="row" wrap align="center" gap="xs">
        {path.map((item, i) => {
          const target = dead.targets[item.key]
          const queue = target?.kind === 'queue' ? ix.queue(target.vhost, target.name) : undefined
          const tone = item.icon === 'refresh' || (i === 0 && path.some(node => node.icon === 'refresh')) ? 'cycle' : target?.kind === 'exchange' ? 'exchange' : i > 0 && queue ? 'danger' : 'source'
          const label = (i === 0 && multiQueues && target && target.vhost !== '/' ? `${target.vhost} / ` : '') + item.label.replace(/^→ /, '') + (item.icon === 'refresh' ? ' ↺' : i > 0 && queue ? ` · ${queue.messages}` : '')
          return <Row gap="xs" align="center" wrap>{i > 0 && <Text muted>→</Text>}{link(item, dead, label, `d-topo-pill d-topo-pill-${tone}`)}</Row>
        })}
      </KitBox>) : <Text muted>{term ? 'Nothing matches the filter.' : 'No queue has a dead-letter exchange.'}</Text>}
    </KitBox>
  </KitBox>
}
