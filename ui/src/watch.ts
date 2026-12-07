// Watchlist (pinned queues): pure helpers shared by the worker and the panel.
// The panel keeps the list in plugin storage under WATCHLIST_KEY; the worker reads it every poll.
import { buildRows, formatInt, METRIC_LABEL, RANK, type Config, type Level, type QueueRow, type RawQueue, type Snapshot, type WatchEntry, type WatchedQueue } from './model'

export const WATCHLIST_KEY = 'watchlist'
/** Storage key of one profile's watchlist: the Default profile keeps WATCHLIST_KEY, others `watchlist:<id>`. */
export const watchlistKey = (profileId: string): string => profileId === 'default' ? WATCHLIST_KEY : `${WATCHLIST_KEY}:${profileId}`
/** Whether a storage key is some profile's watchlist. */
export const isWatchlistKey = (key: string): boolean => key === WATCHLIST_KEY || key.startsWith(`${WATCHLIST_KEY}:`)
export const MAX_WATCHED = 50

export const watchKey = (e: { vhost: string; name: string }): string => `${e.vhost}|${e.name}`

const threshold = (v: unknown): number | undefined =>
  typeof v === 'number' && Number.isInteger(v) && v > 0 ? v : undefined

/** Validates whatever storage holds: drops malformed and duplicate entries, keeps order. */
export function parseWatchlist(value: unknown): WatchEntry[] {
  if (!Array.isArray(value)) return []
  const seen = new Set<string>()
  const out: WatchEntry[] = []
  for (const item of value) {
    if (!item || typeof item !== 'object') continue
    const { vhost, name, warnAt, dangerAt } = item as Record<string, unknown>
    if (typeof name !== 'string' || !name || typeof vhost !== 'string') continue
    const entry: WatchEntry = { vhost: vhost || '/', name }
    const w = threshold(warnAt), d = threshold(dangerAt)
    if (w !== undefined) entry.warnAt = w
    if (d !== undefined) entry.dangerAt = d
    const key = watchKey(entry)
    if (seen.has(key)) continue
    seen.add(key)
    out.push(entry)
    if (out.length >= MAX_WATCHED) break
  }
  return out
}

/** One watched queue's level from its own thresholds on the configured metric. */
export function evaluateWatched(entry: WatchEntry, row: QueueRow | null, config: Config): WatchedQueue {
  const key = watchKey(entry)
  if (!row) {
    const outside = config.vhost && entry.vhost !== config.vhost ? ` (outside vhost ${config.vhost})` : ''
    return { ...entry, key, row: null, value: null, level: 'warning', reasons: [`${entry.name}: queue not found${outside}`], spark: [] }
  }
  const value = row[config.metric]
  const label = METRIC_LABEL[config.metric]
  let level: Level = 'ok'
  const reasons: string[] = []
  if (entry.dangerAt && value >= entry.dangerAt) {
    level = 'danger'
    reasons.push(`${entry.name}: ${label} ${formatInt(value)} ≥ ${formatInt(entry.dangerAt)}`)
  } else if (entry.warnAt && value >= entry.warnAt) {
    level = 'warning'
    reasons.push(`${entry.name}: ${label} ${formatInt(value)} ≥ ${formatInt(entry.warnAt)}`)
  }
  return { ...entry, key, row, value, level, reasons, spark: [] }
}

/**
 * Adds `watched` to a fresh snapshot, looking queues up in the full raw list (not just the top
 * MAX_QUEUES, and ignoring the queue regex), and folds their levels and reasons into the overall ones.
 */
export function applyWatchlist(snapshot: Snapshot, queues: RawQueue[], config: Config, entries: WatchEntry[]): Snapshot {
  if (entries.length === 0) return { ...snapshot, watched: [] }
  const wanted = new Set(entries.map(watchKey))
  const rows = new Map<string, QueueRow>()
  for (const row of buildRows(queues, config, false)) if (wanted.has(row.key)) rows.set(row.key, row)
  const watched = entries.map((entry) => evaluateWatched(entry, rows.get(watchKey(entry)) ?? null, config))
  let level = snapshot.level
  const reasons = [...snapshot.reasons]
  for (const w of watched) {
    if (RANK[w.level] > RANK[level]) level = w.level
    reasons.push(...w.reasons)
  }
  return { ...snapshot, watched, level, reasons }
}

/** Adds a queue to the list (no-op when present); thresholds start unset. */
export function addWatch(list: WatchEntry[], vhost: string, name: string): WatchEntry[] {
  if (!name || list.length >= MAX_WATCHED || list.some((e) => e.vhost === vhost && e.name === name)) return list
  return [...list, { vhost, name }]
}

export function removeWatch(list: WatchEntry[], key: string): WatchEntry[] {
  return list.filter((e) => watchKey(e) !== key)
}

/** Sets or clears (undefined) one threshold of one entry. */
export function setWatchThreshold(list: WatchEntry[], key: string, field: 'warnAt' | 'dangerAt', value: number | undefined): WatchEntry[] {
  return list.map((e) => {
    if (watchKey(e) !== key) return e
    const next: WatchEntry = { ...e }
    if (value === undefined) delete next[field]
    else next[field] = value
    return next
  })
}

/** "" or "0" → undefined (cleared); a positive integer → it; anything else → null (invalid). */
export function parseThreshold(text: string): number | undefined | null {
  const t = text.trim().replace(/[,_\s]/g, '')
  if (!t) return undefined
  if (!/^\d+$/.test(t)) return null
  const n = Number(t)
  if (n === 0) return undefined
  return Number.isSafeInteger(n) ? n : null
}
