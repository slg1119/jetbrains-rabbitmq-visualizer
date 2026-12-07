import { assert, test } from 'orca/testing'
import type { TrendPoint } from './model'
import { appendPoint, buildTrends, decodeStore, downsample, emptyStore, encodeStore, record, trendRange, withTrends, TOTAL_SCHEME, QUEUE_SCHEME, TREND_WIDTH } from './history'
import { applyWatchlist } from './watch'
import { DEFAULT_CONFIG, summarize } from './model'

const point = (at: number, messages = 0): TrendPoint => ({ at, messages, ready: messages, unacked: 0, publishRate: 1.234, deliverRate: 0, consumers: 1 })
const HOUR = 3_600_000, DAY = 24 * HOUR

test('downsample keeps the last hour at 5 s, then one point per minute up to 24 h', () => {
  const now = 2 * DAY
  const points: TrendPoint[] = []
  for (let at = now - 30 * HOUR; at <= now; at += 2_000) points.push(point(at))
  const out = downsample(points, now, TOTAL_SCHEME)
  assert.equal(out[0].at >= now - DAY, true)
  const recent = out.filter(p => p.at >= now - HOUR)
  assert.equal(recent.length >= 719 && recent.length <= 721, true)
  const older = out.filter(p => p.at < now - HOUR)
  assert.equal(older.length >= 1379 && older.length <= 1381, true)
  assert.equal(out.length <= TOTAL_SCHEME.cap, true)
  assert.deepEqual(downsample(out, now, TOTAL_SCHEME), out)
  const queue = downsample(points, now, QUEUE_SCHEME)
  assert.equal(queue.length <= QUEUE_SCHEME.cap, true)
  assert.equal(queue.filter(p => p.at >= now - HOUR).length <= 121, true)
})

test('cap drops the oldest points', () => {
  const points = Array.from({ length: 50 }, (_, i) => point(i * 1000))
  const out = downsample(points, 50_000, { recentMs: HOUR, recentBucketMs: 1, bucketMs: 1, maxAgeMs: DAY, cap: 10 })
  assert.deepEqual(out.map(p => p.at), points.slice(-10).map(p => p.at))
  assert.deepEqual(appendPoint(out, point(49_000, 7), TOTAL_SCHEME).at(-1)?.messages, 7)
})

test('trendRange buckets to at most 60 values with min, max, first and current', () => {
  const now = HOUR
  const points = Array.from({ length: 720 }, (_, i) => point(i * 5_000 + 5_000, i))
  const r = trendRange(points, HOUR, now)
  assert.equal(r.points, 720)
  assert.equal(r.series.messages.values.length, TREND_WIDTH)
  assert.equal(r.series.messages.min, 0)
  assert.equal(r.series.messages.max, 719)
  assert.equal(r.series.messages.first, 0)
  assert.equal(r.series.messages.current, 719)
  assert.equal(r.series.publishRate.values[0], 1.23)
  const five = buildTrends(points, now)['5m']
  assert.equal(five.points, 60)
  assert.equal(five.series.messages.first, 660)
  const empty = trendRange([], HOUR, now)
  assert.deepEqual(empty.series.ready, { values: [], min: 0, max: 0, first: 0, current: 0 })
})

test('record, encode and decode round-trip; watched queues keep their own history', () => {
  const raw = { overview: {}, nodes: [], queues: [{ name: 'orders', vhost: '/', messages: 5, consumers: 1 }] }
  let store = emptyStore()
  let s = summarize(raw, DEFAULT_CONFIG, [], 1_000)
  for (let i = 0; i < 4; i++) {
    s = applyWatchlist(summarize({ ...raw, queues: [{ ...raw.queues[0], messages: 5 + i }] }, DEFAULT_CONFIG, [], 1_000 + i * 30_000), [{ ...raw.queues[0], messages: 5 + i }], DEFAULT_CONFIG, [{ vhost: '/', name: 'orders' }])
    store = record(store, s)
  }
  assert.equal(store.total.length, 4)
  assert.equal(store.queues['/|orders'].length, 4)
  const withT = withTrends(s, store, 'messages')
  assert.deepEqual(withT.watched[0].spark, [5, 6, 7, 8])
  assert.equal(withT.trends?.['1h'].series.messages.current, 8)
  const stored = JSON.parse(JSON.stringify(encodeStore(store)))
  assert.equal(stored.v, 1)
  assert.deepEqual(decodeStore(stored, s.fetchedAt), store)
  assert.deepEqual(decodeStore({ v: 2 }, 0), emptyStore())
  assert.deepEqual(decodeStore({ v: 1, total: [[1, 2], 'x', [5, 1, 1, 0, 0, 0, 1]], queues: [] }, 10).total.map(p => p.at), [5])
  const unwatched = record(store, { ...s, watched: [] })
  assert.deepEqual(Object.keys(unwatched.queues), [])
})
