// "Watched queues" section of the Overview tab. The list lives in plugin storage (WATCHLIST_KEY), so
// the worker sees every edit and puts the queues first in the status bar.
//
// Not a `persist: 'storage'` atom: there, a set made while the previous write's change event is still
// on its way is overwritten by that stale event (an add then a quick remove, or typing a threshold,
// lost edits). Here writes are queued in order, and change events are ignored while any is pending.
import { atom, read, set, update, storage, Text, Badge, Input } from 'orca'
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

const editing = atom<string | null>(null)
function WatchRow({ entry, watched, metric, onOpen }: { entry: WatchEntry; watched: WatchedQueue | undefined; metric: string; onOpen: (vhost: string, name: string) => void }) {
  const key = watchKey(entry)
  const row = watched?.row
  const limits = [entry.warnAt ? `warn ${formatInt(entry.warnAt)}` : '', entry.dangerAt ? `critical ${formatInt(entry.dangerAt)}` : ''].filter(Boolean).join(' · ')
  const value = watched?.value
  const tone = watched?.level === 'danger' || (row?.isDlq && row.messages > 0) ? 'danger' : watched?.level === 'warning' ? 'warning' : 'neutral'
  const counts = row ? `Ready ${formatCompact(row.ready)} · Unacked ${formatCompact(row.unacked)} · Consumers ${formatInt(row.consumers)}` : ''
  const settings = `vhost ${entry.vhost}${limits ? ` · ${limits}` : ''}`
  const meta = row ? <><Text>{counts}</Text><Text>{' · '}</Text><Text>{settings}</Text></> : watched?.reasons[0] ?? 'Waiting for the next refresh…'
  return <KitBox className="d-watch-row" gap="xs">
    <ListRow title={entry.name} onPress={row ? () => onOpen(entry.vhost, entry.name) : undefined} badges={levelBadge(watched)}
      meta={meta} tooltip={entry.name}
      trailing={<>
        <KitBox className="d-row-menu"><MenuButton id={`watch:${key}`} icon="more" accessibleLabel={`Actions for ${entry.name}`} items={[
          { label: 'Edit thresholds', onPress: () => set(editing, read(editing) === key ? null : key) },
          { label: `Stop watching ${entry.name}`, onPress: () => { if (read(editing) === key) set(editing, null); save(removeWatch(current(), key)) } }
        ]}/></KitBox>
        <KitBox className={`h-queue-depth ${tone}`} align="end">
          <Text weight="semibold" tone={tone}>{value == null ? '—' : formatInt(value)}</Text>
          <Spark values={watched?.spark ?? []} tone={tone}/>
        </KitBox>
      </>}/>
    {read(editing) === key && <KitBox className="f1-form" gap="md"><Text muted size="xs">On {metric}; empty or 0 is off</Text><KitBox className="f1-form-pair" direction="row" gap="md">
      <ThresholdInput entry={entry} field="warnAt" label="Warn at"/>
      <ThresholdInput entry={entry} field="dangerAt" label="Critical at"/>
    </KitBox></KitBox>}
  </KitBox>
}
export function WatchedQueues({ snapshot: s, onOpen }: { snapshot: Snapshot; onOpen: (vhost: string, name: string) => void }) {
  const list = current()
  if (!list.length && !read(saveError)) return null
  const byKey = new Map(s.watched.map(w => [w.key, w]))
  const metric = (METRIC_LABEL[s.metric] ?? 'Messages').toLowerCase()
  return <KitBox className="d-overview-watched" gap="none">
    <SectionHeader title="Watched" aside={String(list.length)}/>
    {read(saveError) ? <Text tone="danger" size="xs">{read(saveError)}</Text> : null}
    {list.map(entry => <WatchRow entry={entry} watched={byKey.get(watchKey(entry))} metric={metric} onOpen={onOpen}/>)}
  </KitBox>
}
export function watchMenu(vhost: string, name: string) {
  const watched = current().some(e => e.vhost === vhost && e.name === name)
  return { label: watched ? 'Stop watching' : 'Watch queue', disabled: !watched && current().length >= MAX_WATCHED, onPress: () => save(watched ? removeWatch(current(), watchKey({vhost,name})) : addWatch(current(),vhost,name)) }
}
