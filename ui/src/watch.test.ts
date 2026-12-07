import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, MAX_QUEUES, summarize, statusBarState, watchedText, STATUS_TEXT_MAX, type RawQueue } from './model'
import { addWatch, applyWatchlist, parseThreshold, parseWatchlist, removeWatch, setWatchThreshold, watchKey } from './watch'

const big: RawQueue[] = Array.from({ length: MAX_QUEUES + 50 }, (_, i) => ({ name: `bulk-${i}`, vhost: '/', messages: 1000 + i, consumers: 1 }))
const raw = (extra: RawQueue[] = []) => ({ overview: {}, nodes: [], queues: [...big, ...extra] })

test('parseWatchlist keeps valid unique entries in order', () => {
  const list = parseWatchlist([
    { vhost: '/', name: 'orders', warnAt: 10, dangerAt: 0 },
    { vhost: '/', name: 'orders' },
    { vhost: '', name: 'payments', warnAt: 2.5 },
    { name: 'no-vhost' }, null, 'x', { vhost: '/', name: '' }
  ])
  assert.deepEqual(list, [{ vhost: '/', name: 'orders', warnAt: 10 }, { vhost: '/', name: 'payments' }])
  assert.deepEqual(parseWatchlist(null), [])
  assert.deepEqual(parseWatchlist({ a: 1 }), [])
})

test('watched queues are found outside the top list and their thresholds feed the overall level', () => {
  const config = { ...DEFAULT_CONFIG, warnAt: 0, dangerAt: 0, queueFilter: '^bulk' }
  const extra = [{ name: 'tiny', vhost: '/', messages: 3, messages_ready: 2, messages_unacknowledged: 1, consumers: 0 }]
  const base = summarize(raw(extra), config, [], 1)
  assert.equal(base.queues.some(q => q.name === 'tiny'), false)
  assert.equal(base.level, 'ok')
  const s = applyWatchlist(base, raw(extra).queues, config, [{ vhost: '/', name: 'tiny', warnAt: 2 }, { vhost: '/', name: 'gone' }])
  assert.equal(s.watched.length, 2)
  assert.equal(s.watched[0].row?.ready, 2)
  assert.equal(s.watched[0].value, 3)
  assert.equal(s.watched[0].level, 'warning')
  assert.equal(s.watched[1].row, null)
  assert.match(s.watched[1].reasons[0], /gone: queue not found/)
  assert.equal(s.level, 'warning')
  assert.equal(s.reasons.length, 2)
  const danger = applyWatchlist(base, raw(extra).queues, config, [{ vhost: '/', name: 'tiny', dangerAt: 3 }])
  assert.equal(danger.level, 'danger')
  assert.equal(statusBarState(danger).tone, 'danger')
  assert.equal(applyWatchlist(base, raw(extra).queues, { ...config, metric: 'ready' }, [{ vhost: '/', name: 'tiny', dangerAt: 3 }]).level, 'ok')
})

test('status bar shows watched queues first and stays short', () => {
  const config = { ...DEFAULT_CONFIG, warnOnDlq: false }
  const extra = [{ name: 'orders', vhost: '/', messages: 120, consumers: 1 }, { name: 'payments', vhost: '/', messages: 3, consumers: 1 }, { name: 'jobs.dlq', vhost: '/', messages: 1500 }]
  const base = summarize(raw(extra), config, [], 1)
  const s = applyWatchlist(base, raw(extra).queues, config, [{ vhost: '/', name: 'orders' }, { vhost: '/', name: 'payments' }])
  const state = statusBarState(s)
  assert.equal(state.text, 'orders 120 · payments 3 · DLQ 1.5k')
  assert.match(state.tooltip, /^Watched:\n  orders  R 0 · U 0 · C 1\n  payments/)
  assert.match(statusBarState(base).text, /^\d[\d.]*k msgs/)
  const many = applyWatchlist(base, raw(extra).queues, config, ['orders', 'payments', 'bulk-1', 'bulk-2', 'bulk-3', 'bulk-4'].map(name => ({ vhost: '/', name })))
  const text = statusBarState(many).text
  assert.equal(text.length <= STATUS_TEXT_MAX, true)
  assert.match(text, /^orders 120 · payments 3 · .*\+\d more · DLQ 1\.5k$/)
  const long = watchedText([{ ...many.watched[0], name: 'orders.events.processing.with.a.very.long.suffix', value: 0 }], 'DLQ 2')
  assert.equal(long.length <= STATUS_TEXT_MAX, true)
  assert.match(long, /…/)
})

test('list editing helpers', () => {
  let list = addWatch([], '/', 'orders')
  list = addWatch(list, '/', 'orders')
  list = addWatch(list, 'other', 'orders')
  assert.equal(list.length, 2)
  list = setWatchThreshold(list, '/|orders', 'warnAt', 50)
  assert.deepEqual(list[0], { vhost: '/', name: 'orders', warnAt: 50 })
  list = setWatchThreshold(list, '/|orders', 'warnAt', undefined)
  assert.deepEqual(list[0], { vhost: '/', name: 'orders' })
  assert.deepEqual(removeWatch(list, watchKey(list[0])).map(watchKey), ['other|orders'])
  assert.equal(parseThreshold(''), undefined)
  assert.equal(parseThreshold('0'), undefined)
  assert.equal(parseThreshold('1,500'), 1500)
  assert.equal(parseThreshold('abc'), null)
  assert.equal(parseThreshold('-3'), null)
})
