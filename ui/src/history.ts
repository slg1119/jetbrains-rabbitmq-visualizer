// Long trend history: pure helpers. The worker appends a point per successful poll, persists the
// store under HISTORY_KEY (so trends survive restarts) and posts bucketed series in the snapshot.
import { TREND_METRICS, TREND_RANGES, type QueueRow, type Snapshot, type ThresholdMetric, type TrendMetric, type TrendPoint, type TrendRange, type TrendRangeId, type Trends } from './model'

export const HISTORY_KEY = 'history'
/** Storage key of one profile's history: the Default profile keeps HISTORY_KEY, others `history:<id>`. */
export const historyKey = (profileId: string): string => profileId === 'default' ? HISTORY_KEY : `${HISTORY_KEY}:${profileId}`
/** Widest sparkline, in characters (one bucket each). */
export const TREND_WIDTH = 60
export const SPARK_WIDTH = 30

/**
 * Downsampling: points newer than `recentMs` keep one per `recentBucketMs`, older ones one per
 * `bucketMs`, nothing older than `maxAgeMs`, and at most `cap` points (oldest dropped).
 */
export type Scheme = { recentMs: number; recentBucketMs: number; bucketMs: number; maxAgeMs: number; cap: number }
/** Totals: the last hour at poll resolution (≥ 5 s apart: 720 points), then 1/min to 24 h (1,380). */
export const TOTAL_SCHEME: Scheme = { recentMs: 3_600_000, recentBucketMs: 5_000, bucketMs: 60_000, maxAgeMs: 86_400_000, cap: 2_100 }
/** Each watched queue: the last hour at 30 s (120 points), then 1/min to 24 h (1,380). */
export const QUEUE_SCHEME: Scheme = { recentMs: 3_600_000, recentBucketMs: 30_000, bucketMs: 60_000, maxAgeMs: 86_400_000, cap: 1_500 }

export type HistoryStore = { total: TrendPoint[]; queues: Record<string, TrendPoint[]> }
export const emptyStore = (): HistoryStore => ({ total: [], queues: {} })

/** Keeps the last point of each bucket; idempotent, so applying it every poll is safe. */
export function downsample(points: TrendPoint[], now: number, scheme: Scheme): TrendPoint[] {
  const oldest = now - scheme.maxAgeMs
  const recent = now - scheme.recentMs
  const out: TrendPoint[] = []
  let lastBucket = ''
  for (const p of points) {
    if (p.at < oldest || p.at > now) continue
    const size = p.at >= recent ? scheme.recentBucketMs : scheme.bucketMs
    const bucket = `${size}:${Math.floor(p.at / size)}`
    if (bucket === lastBucket) out[out.length - 1] = p
    else out.push(p)
    lastBucket = bucket
  }
  return out.length > scheme.cap ? out.slice(-scheme.cap) : out
}

export function appendPoint(points: TrendPoint[], point: TrendPoint, scheme: Scheme): TrendPoint[] {
  return downsample([...points.filter((p) => p.at < point.at), point], point.at, scheme)
}

export function totalPoint(s: Snapshot): TrendPoint {
  const t = s.totals
  return { at: s.fetchedAt, messages: t.messages, ready: t.ready, unacked: t.unacked, publishRate: t.publishRate, deliverRate: t.deliverRate, consumers: t.consumers }
}

export function queuePoint(row: QueueRow, at: number): TrendPoint {
  return { at, messages: row.messages, ready: row.ready, unacked: row.unacked, publishRate: row.publishRate, deliverRate: row.deliverRate, consumers: row.consumers }
}

/** Adds a successful snapshot's points; queues no longer watched lose their history. */
export function record(store: HistoryStore, s: Snapshot): HistoryStore {
  if (s.status !== 'ok') return store
  const queues: Record<string, TrendPoint[]> = {}
  for (const w of s.watched) {
    const previous = store.queues[w.key] ?? []
    queues[w.key] = w.row ? appendPoint(previous, queuePoint(w.row, s.fetchedAt), QUEUE_SCHEME) : downsample(previous, s.fetchedAt, QUEUE_SCHEME)
  }
  return { total: appendPoint(store.total, totalPoint(s), TOTAL_SCHEME), queues }
}

const round = (n: number) => Math.round(n * 100) / 100

/** Points within (now - rangeMs, now], averaged into at most `width` equal time buckets. */
export function trendRange(points: TrendPoint[], rangeMs: number, now: number, width = TREND_WIDTH, metrics: readonly TrendMetric[] = TREND_METRICS): TrendRange {
  const from = now - rangeMs
  const inRange = points.filter((p) => p.at > from && p.at <= now)
  const bucketMs = rangeMs / width
  const buckets: TrendPoint[][] = []
  if (inRange.length <= width) for (const p of inRange) buckets.push([p])
  else {
    let current = -1
    for (const p of inRange) {
      const index = Math.min(width - 1, Math.floor((p.at - from) / bucketMs))
      if (index !== current) { buckets.push([]); current = index }
      buckets[buckets.length - 1].push(p)
    }
  }
  const series = {} as TrendRange['series']
  for (const m of metrics) {
    const raw = inRange.map((p) => p[m])
    series[m] = {
      values: buckets.map((b) => round(b.reduce((sum, p) => sum + p[m], 0) / b.length)),
      min: raw.length ? Math.min(...raw) : 0,
      max: raw.length ? Math.max(...raw) : 0,
      first: raw.length ? raw[0] : 0,
      current: raw.length ? raw[raw.length - 1] : 0
    }
  }
  return { from, to: now, points: inRange.length, series }
}

export function buildTrends(points: TrendPoint[], now: number): Trends {
  const out = {} as Trends
  for (const id of Object.keys(TREND_RANGES) as TrendRangeId[]) out[id] = trendRange(points, TREND_RANGES[id], now)
  return out
}

/** Adds trends and each watched queue's mini sparkline (last hour, threshold metric) to a snapshot. */
export function withTrends(s: Snapshot, store: HistoryStore, metric: ThresholdMetric, now = s.fetchedAt): Snapshot {
  if (store.total.length === 0) return s
  return {
    ...s,
    trends: buildTrends(store.total, now),
    watched: s.watched.map((w) => ({ ...w, spark: trendRange(store.queues[w.key] ?? [], TREND_RANGES['1h'], now, SPARK_WIDTH, [metric]).series[metric].values }))
  }
}

// ---------------------------------------------------------------------------
// Storage format: compact tuples [at, messages, ready, unacked, publishRate, deliverRate, consumers].

type Tuple = number[]
export type StoredHistory = { v: 1; total: Tuple[]; queues: Record<string, Tuple[]> }

const toTuple = (p: TrendPoint): Tuple => [p.at, p.messages, p.ready, p.unacked, round(p.publishRate), round(p.deliverRate), p.consumers]

function fromTuples(value: unknown): TrendPoint[] {
  if (!Array.isArray(value)) return []
  const out: TrendPoint[] = []
  for (const t of value) {
    if (!Array.isArray(t) || t.length < 7 || !t.slice(0, 7).every((n) => typeof n === 'number' && Number.isFinite(n))) continue
    const [at, messages, ready, unacked, publishRate, deliverRate, consumers] = t as number[]
    if (out.length && at <= out[out.length - 1].at) continue
    out.push({ at, messages, ready, unacked, publishRate, deliverRate, consumers })
  }
  return out
}

export function encodeStore(store: HistoryStore): StoredHistory {
  const queues: Record<string, Tuple[]> = {}
  for (const [key, points] of Object.entries(store.queues)) queues[key] = points.map(toTuple)
  return { v: 1, total: store.total.map(toTuple), queues }
}

/** Reads what storage holds, dropping anything malformed, and re-applies the schemes at `now`. */
export function decodeStore(value: unknown, now: number): HistoryStore {
  if (!value || typeof value !== 'object' || (value as { v?: unknown }).v !== 1) return emptyStore()
  const v = value as { total?: unknown; queues?: unknown }
  const queues: Record<string, TrendPoint[]> = {}
  if (v.queues && typeof v.queues === 'object' && !Array.isArray(v.queues)) {
    for (const [key, points] of Object.entries(v.queues)) queues[key] = downsample(fromTuples(points), now, QUEUE_SCHEME)
  }
  return { total: downsample(fromTuples(v.total), now, TOTAL_SCHEME), queues }
}
