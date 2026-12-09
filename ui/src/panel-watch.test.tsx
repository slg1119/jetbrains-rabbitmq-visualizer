import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from './panel'
import { DEFAULT_CONFIG, summarize } from './model'
import { applyWatchlist } from './watch'
import { buildTrends } from './history'

const raw = { overview: {}, nodes: [], queues: [
  { name: 'jobs', vhost: '/', messages: 35, messages_ready: 30, messages_unacknowledged: 5, consumers: 2 },
  { name: 'emails', vhost: '/', messages: 8, messages_ready: 8, consumers: 1 }
] }
const now = 10_000_000
const base = summarize(raw, DEFAULT_CONFIG, [], now)
const points = Array.from({ length: 120 }, (_, i) => ({ at: now - (119 - i) * 5_000, messages: 40 + i, ready: 30, unacked: 5, publishRate: 2, deliverRate: 1, consumers: 3 }))
const withWatch = { ...applyWatchlist(base, raw.queues, DEFAULT_CONFIG, [{ vhost: '/', name: 'jobs', warnAt: 20 }]), trends: buildTrends(points, now) }

test('adding and removing a watched queue updates storage', async () => {
  const host = mockHost({ requests: { 'rmq.snapshot': () => base, 'rmq.refresh': () => base } })
  const view = await mount(panel, { host })
  try {
    assert.equal(view.find({ text: 'Watched' }), null)
    await view.select({label:'Queue Visualizer views'},'queues')
    await view.press({ label:'Actions for emails' })
    await view.press({ text:'Watch queue' })
    await view.select({label:'Queue Visualizer views'},'overview')
    assert.deepEqual(host.data().storage.watchlist, [{ vhost: '/', name: 'emails' }])
    assert.ok(view.find({ text: 'emails', type: 'Text' }))
    await view.press({ label: 'Actions for emails' })
    await view.press({ text: 'Stop watching emails' })
    assert.deepEqual(host.data().storage.watchlist, [])
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('watched rows show counts and level, thresholds edit storage, trends show deltas', async () => {
  const host = mockHost({ storage: { watchlist: [{ vhost: '/', name: 'jobs', warnAt: 20 }] }, requests: { 'rmq.snapshot': () => withWatch, 'rmq.refresh': () => withWatch } })
  const view = await mount(panel, { host })
  try {
    assert.ok(view.find({ text: 'Ready 30 · Unacked 5 · Consumers 2 · vhost / · warn 20' }))
    assert.ok(view.find({ type: 'Badge', text: 'Warning' }))
    await view.press({ label: 'Actions for jobs' })
    await view.press({ text: 'Edit thresholds' })
    await view.type({ label: 'Critical at' }, '100')
    assert.deepEqual(host.data().storage.watchlist, [{ vhost: '/', name: 'jobs', warnAt: 20, dangerAt: 100 }])
    await view.type({ label: 'Warn at' }, 'x')
    assert.equal(view.find({ label: 'Warn at' })?.props.invalid, true)
    assert.deepEqual(host.data().storage.watchlist, [{ vhost: '/', name: 'jobs', warnAt: 20, dangerAt: 100 }])
    await view.type({ label: 'Warn at' }, '', { replace: true })
    assert.deepEqual(host.data().storage.watchlist, [{ vhost: '/', name: 'jobs', dangerAt: 100 }])
    assert.ok(view.find({ text: 'Throughput' }))
    await view.press({ type: 'Button', text: 'msg/s' })
    await view.press({ type: 'Button', text: 'Last 5 minutes' })
    assert.ok(view.find({ text: 'Throughput' }))
    assert.equal(view.persisted.plugin.trendRange, '5m')
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})
