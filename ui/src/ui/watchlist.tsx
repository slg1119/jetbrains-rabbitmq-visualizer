// "Watched queues" section of the Overview tab. The list lives in plugin storage (WATCHLIST_KEY), so
// the worker sees every edit and puts the queues first in the status bar.
//
// Not a `persist: 'storage'` atom: there, a set made while the previous write's change event is still
// on its way is overwritten by that stale event (an add then a quick remove, or typing a threshold,
// lost edits). Here writes are queued in order, and change events are ignored while any is pending.
import { atom, read, set, update, storage, Stack, Row, Text, Badge, Button, Select, Input, Progress } from 'orca'
import { formatCompact, formatInt, METRIC_LABEL, type Snapshot, type WatchEntry, type WatchedQueue } from '../model'
import { KitBox, SectionHeader, ListRow, MenuButton, Spark } from './kit'
import { addWatch, parseThreshold, parseWatchlist, removeWatch, setWatchThreshold, watchKey, watchlistKey, WATCHLIST_KEY, MAX_WATCHED } from '../watch'

/** The list as last loaded or edited; null until the first load. */
const entries = atom<WatchEntry[] | null>('watchEntries', null)
const saveError = atom('watchSaveError', '')
let pending = 0
let queue: Promise<unknown> = Promise.resolve()
/** The active profile's watchlist key (src/profiles.ts): the Default profile keeps WATCHLIST_KEY. */
let listKey = WATCHLIST_KEY

async function reload() {
  const key = listKey
  const value = await storage.get(key)
  if (pending === 0 && key === listKey) set(entries, parseWatchlist(value))
}
/** Follows the profile in use; panel.tsx calls it with each snapshot's profile id. */
export function setWatchlistProfile(profileId: string) {
  const next = watchlistKey(profileId)
  if (next === listKey) return
  listKey = next
  set(entries, null)
  void reload().catch(() => set(entries, []))
}
/** Loads the list and follows changes made elsewhere; call from the panel's setup. */
export function setupWatchlist() {
  pending = 0
  listKey = WATCHLIST_KEY
  void reload().catch(error => { set(entries, read(entries) ?? []); set(saveError, String(error)) })
  return storage.onDidChange(({ key }) => {
    if (key === listKey && pending === 0) void reload().catch(() => {})
  })
}
const current = () => read(entries) ?? []
function save(next: WatchEntry[]) {
  set(entries, next)
  set(saveError, '')
  pending++
  const key = listKey
  queue = queue.then(() => storage.set(key, next))
    .catch(error => set(saveError, `Could not save the watchlist: ${String(error)}`))
    .finally(() => { if (--pending === 0) void reload().catch(() => {}) })
}
const candidate = atom('watchCandidate', '')
/** `${key}|warnAt` → the text typed is not a whole number. */
const invalid = atom<Record<string, boolean>>('watchInvalid', {})

function levelBadge(w: WatchedQueue | undefined) {
  if (!w) return <Badge tone="neutral">…</Badge>
  if (!w.row) return <Badge tone="warning">Missing</Badge>
  return <Badge tone={w.level === 'ok' ? 'success' : w.level}>{w.level === 'ok' ? 'OK' : w.level === 'danger' ? 'Critical' : 'Warning'}</Badge>
}

function ThresholdInput({ entry, field, label }: { entry: WatchEntry; field: 'warnAt' | 'dangerAt'; label: string }) {
  const key = watchKey(entry)
  const id = `${key}|${field}`
  return <Input label={label} placeholder="Off" defaultValue={entry[field] ? String(entry[field]) : ''} invalid={read(invalid)[id] === true}
    onChange={text => {
      const value = parseThreshold(text)
      update(invalid, all => ({ ...all, [id]: value === null }))
      if (value !== null) save(setWatchThreshold(current(), key, field, value))
    }}/>
}

const addOpen = atom(false)
const editing = atom<string | null>(null)
function WatchRow({ entry, watched, metric, onOpen }: { entry: WatchEntry; watched: WatchedQueue | undefined; metric: string; onOpen: (vhost: string, name: string) => void }) {
  const key = watchKey(entry)
  const row = watched?.row
  const limits = [entry.warnAt ? `warn ${formatInt(entry.warnAt)}` : '', entry.dangerAt ? `critical ${formatInt(entry.dangerAt)}` : ''].filter(Boolean).join(' · ')
  const limit = entry.dangerAt ?? entry.warnAt
  const value = watched?.value
  return <KitBox className="d-watch-row" gap="xs">
    <ListRow title={entry.name} onPress={row ? () => onOpen(entry.vhost, entry.name) : undefined} badges={levelBadge(watched)}
      meta={row ? `Ready ${formatCompact(row.ready)} · Unacked ${formatCompact(row.unacked)} · Consumers ${formatInt(row.consumers)}` : watched?.reasons[0] ?? 'Waiting for the next refresh…'}
      trailing={<Row gap="xs"><Spark values={watched?.spark ?? []} tone={watched?.level === 'danger' ? 'danger' : watched?.level === 'warning' ? 'warning' : 'neutral'}/>
        <Text weight="semibold">{value == null ? '—' : formatInt(value)}</Text>
        <MenuButton id={`watch:${key}`} icon="more" accessibleLabel={`Actions for ${entry.name}`} items={[
          { label: 'Edit thresholds', onPress: () => set(editing, read(editing) === key ? null : key) },
          { label: `Stop watching ${entry.name}`, onPress: () => { if (read(editing) === key) set(editing, null); save(removeWatch(current(), key)) } }
        ]}/></Row>}/>
    <Text muted size="xs">vhost {entry.vhost}{limits ? ` · ${limits}` : ''}</Text>
    {limit && value != null ? <KitBox className={'d-thin-bar ' + (watched?.level === 'danger' ? 'alarm' : watched?.level === 'warning' ? 'warn' : '')}><Progress label={`${entry.name} threshold`} labelHidden value={Math.min(100,value/limit*100)}/></KitBox> : null}
    {read(editing) === key && <Stack gap="xs"><Text muted size="xs">On {metric}; empty or 0 is off</Text><Row gap="xs">
      <ThresholdInput entry={entry} field="warnAt" label="Warn at"/>
      <ThresholdInput entry={entry} field="dangerAt" label="Critical at"/>
    </Row></Stack>}
  </KitBox>
}
export function WatchedQueues({ snapshot: s, onOpen }: { snapshot: Snapshot; onOpen: (vhost: string, name: string) => void }) {
  const loaded = read(entries)
  const list = loaded ?? []
  const byKey = new Map(s.watched.map(w => [w.key, w]))
  const watchedKeys = new Set(list.map(watchKey))
  const multiVhost = new Set(s.queues.map(q => q.vhost)).size > 1
  const options = s.queues.filter(q => !watchedKeys.has(q.key))
    .sort((a, b) => a.name.localeCompare(b.name) || a.vhost.localeCompare(b.vhost))
    .map(q => ({ value: q.key, label: multiVhost ? `${q.name} (${q.vhost})` : q.name }))
  const picked = options.some(o => o.value === read(candidate)) ? read(candidate) : ''
  const add = () => {
    const q = s.queues.find(q => q.key === picked)
    if (!q) return
    save(addWatch(current(), q.vhost, q.name))
    set(candidate, '')
    set(addOpen, false)
  }
  const metric = (METRIC_LABEL[s.metric] ?? 'Messages').toLowerCase()
  return <Stack gap="sm">
    <SectionHeader title="Watched" aside={<Button variant="ghost" size="sm" icon="add" disabled={list.length >= MAX_WATCHED || !options.length} onPress={() => set(addOpen, !read(addOpen))}>Add</Button>}/>
    {read(saveError) ? <Text tone="danger" size="xs">{read(saveError)}</Text> : null}
    {loaded === null ? <Text muted size="xs">Loading…</Text> : list.length === 0
      ? <Text muted size="xs">Pin queues to show them here first and in the status bar, with their own thresholds.</Text>
      : list.map(entry => <WatchRow entry={entry} watched={byKey.get(watchKey(entry))} metric={metric} onOpen={onOpen}/>)}
    {read(addOpen) && list.length < MAX_WATCHED ? <Row gap="xs" align="end">
      <Select label="Watch a queue" placeholder={options.length ? 'Choose a queue' : 'No more queues'} value={picked} options={options} disabled={!options.length} onChange={v => set(candidate, v)}/>
      <Button icon="add" disabled={!picked} onPress={add}>Watch</Button>
    </Row> : null}
  </Stack>
}

