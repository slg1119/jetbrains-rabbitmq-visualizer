import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, errorSnapshot, summarize, type Level, type Snapshot, type WatchedQueue } from './model'
import { decide, initialNotifyState, THROTTLE_MS, type NotifyPrefs, type NotifyState } from './notify'

const all: NotifyPrefs = { notifyLevel: true, notifyDlq: true, notifyWatch: true }
const base = summarize({ overview: {}, nodes: [], queues: [] }, DEFAULT_CONFIG, [], 0)
const snap = (level: Level, dlq = 0, watched: WatchedQueue[] = []): Snapshot => ({ ...base, level, reasons: level === 'ok' ? [] : [`level ${level}`], dlq: { queues: dlq ? 1 : 0, messages: dlq }, watched })
const watchedQueue = (consumers: number, level: Level = 'ok'): WatchedQueue => ({
  vhost: '/', name: 'orders', key: '/|orders', value: 10, level, reasons: level === 'ok' ? [] : ['orders: Messages 10 ≥ 5'], spark: [],
  row: { key: '/|orders', name: 'orders', vhost: '/', messages: 10, ready: 9, unacked: 1, consumers, state: 'running', publishRate: 0, deliverRate: 0, isDlq: false }
})

/** Runs the snapshots one poll (5 s) apart and returns the kinds notified at each poll. */
function run(snaps: Snapshot[], prefs = all, start = initialNotifyState(), t0 = 1_000_000): { kinds: string[][]; state: NotifyState; titles: string[] } {
  let state = start
  const kinds: string[][] = []
  const titles: string[] = []
  snaps.forEach((s, i) => {
    const d = decide(state, s, t0 + i * 5_000, prefs)
    state = d.state
    kinds.push(d.notifications.map(n => n.kind))
    titles.push(...d.notifications.map(n => n.title))
  })
  return { kinds, state, titles }
}

test('the first poll only records a baseline', () => {
  assert.deepEqual(run([snap('danger', 50, [watchedQueue(0, 'danger')])]).kinds, [[]])
})

test('level must hold two polls; danger and recovery notify once', () => {
  const r = run([snap('ok'), snap('danger'), snap('ok'), snap('danger'), snap('danger'), snap('danger'), snap('warning'), snap('ok'), snap('ok')])
  assert.deepEqual(r.kinds, [[], [], [], [], ['danger'], [], [], [], ['recovered']])
  assert.deepEqual(r.titles, ['RabbitMQ critical', 'RabbitMQ recovered'])
  // Recovery without a preceding danger is silent; warning alone never notifies.
  assert.deepEqual(run([snap('ok'), snap('warning'), snap('warning'), snap('ok'), snap('ok')]).kinds.flat(), [])
  // An unreachable broker is a danger too.
  const down = errorSnapshot(base, base.url, 'connect ECONNREFUSED', 0)
  assert.deepEqual(run([snap('ok'), down, down]).titles, ['RabbitMQ is down'])
})

test('at most one notification per kind per 5 minutes', () => {
  const flap = [snap('ok'), snap('danger'), snap('danger'), snap('ok'), snap('ok'), snap('danger'), snap('danger')]
  const r = run(flap)
  assert.deepEqual(r.kinds.flat(), ['danger', 'recovered'])
  const later = run([snap('ok'), snap('ok'), snap('danger'), snap('danger')], all, r.state, 1_000_000 + 30_000 + THROTTLE_MS)
  // The flap ended in danger, so the first confirmed ok is a recovery, then the next danger is allowed again.
  assert.deepEqual(later.kinds.flat(), ['recovered', 'danger'])
})

test('dead letters notify after two rising polls and report the rise once throttling ends', () => {
  const r = run([snap('ok', 0), snap('ok', 5), snap('ok', 5), snap('ok', 5), snap('ok', 9), snap('ok', 12)])
  assert.deepEqual(r.kinds, [[], [], ['dlq'], [], [], []])
  // A drop (purge) lowers the baseline; a single blip that disappears never notifies.
  assert.deepEqual(run([snap('ok', 10), snap('ok', 2), snap('ok', 3), snap('ok', 2)]).kinds.flat(), [])
  // Throttled rises are kept and reported after the window.
  const after = run([snap('ok', 12), snap('ok', 12)], all, r.state, 1_000_000 + THROTTLE_MS + 10_000)
  assert.deepEqual(after.kinds.flat(), ['dlq'])
})

test('watched queue losing consumers or crossing its threshold notifies', () => {
  const r = run([snap('ok', 0, [watchedQueue(2)]), snap('ok', 0, [watchedQueue(0)]), snap('ok', 0, [watchedQueue(0)]), snap('ok', 0, [watchedQueue(0, 'warning')]), snap('ok', 0, [watchedQueue(0, 'warning')])])
  assert.deepEqual(r.kinds, [[], [], ['consumers'], [], ['threshold']])
  assert.deepEqual(r.titles, ['RabbitMQ: orders has no consumers', 'RabbitMQ: orders warning'])
  // A queue added mid-run starts a baseline instead of notifying.
  assert.deepEqual(run([snap('ok'), snap('ok', 0, [watchedQueue(0, 'danger')]), snap('ok', 0, [watchedQueue(0, 'danger')])]).kinds.flat(), [])
})

test('turned-off kinds stay silent but keep tracking', () => {
  const off = { notifyLevel: false, notifyDlq: false, notifyWatch: false }
  const r = run([snap('ok', 0, [watchedQueue(1)]), snap('danger', 4, [watchedQueue(0, 'danger')]), snap('danger', 8, [watchedQueue(0, 'danger')])], off)
  assert.deepEqual(r.kinds.flat(), [])
  assert.equal(r.state.level?.confirmed, 'danger')
  assert.equal(r.state.dlq?.baseline, 8)
})
