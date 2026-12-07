import { assert, mockHost, mountWorker, test } from 'orca/testing'
import * as main from './worker'

/** Stubs the three polling endpoints; `queues()` is read on every poll. */
function stubBroker(queues: () => unknown[]) {
  const original = globalThis.fetch
  globalThis.fetch = async input => {
    const url = String(input)
    return new Response(JSON.stringify(url.includes('/api/overview') ? {} : url.includes('/api/queues') ? queues() : []))
  }
  return () => { globalThis.fetch = original }
}
const bulk = Array.from({ length: 320 }, (_, i) => ({ name: `bulk-${i}`, vhost: '/', messages: 1000 + i, messages_ready: 1000 + i, consumers: 1 }))

test('watched queue thresholds drive status bar text and tone, even outside the top 300', async () => {
  let orders = 5
  const restore = stubBroker(() => [...bulk, { name: 'orders', vhost: '/', messages: orders, messages_ready: orders, consumers: 1 }])
  const host = mockHost({ storage: { watchlist: [{ vhost: '/', name: 'orders', warnAt: 10, dangerAt: 50 }] }, settings: { warnAt: 0, dangerAt: 0 } })
  const worker = await mountWorker(main, { host })
  try {
    let s = await worker.request('rmq.refresh')
    assert.equal(s.queues.some(q => q.name === 'orders'), false)
    assert.equal(s.watched[0].row?.messages, 5)
    let update = host.callsOf('statusBar.update').at(-1) as { text: string; tone: string; tooltip: string }
    assert.equal(update.text, 'orders 5')
    assert.equal(update.tone, 'success')
    assert.match(update.tooltip, /^Watched:\n  orders  R 5 · U 0 · C 1/)
    orders = 60
    s = await worker.request('rmq.refresh')
    assert.equal(s.level, 'danger')
    update = host.callsOf('statusBar.update').at(-1) as { text: string; tone: string; tooltip: string }
    assert.equal(update.text, 'orders 60')
    assert.equal(update.tone, 'danger')
    assert.match(s.reasons.join('\n'), /orders: Messages 60 ≥ 50/)
    // History is persisted for the next start.
    const stored = host.data().storage.history as { v: number; total: unknown[] }
    assert.equal(stored.v, 1)
    assert.equal(stored.total.length >= 1, true)
    assert.ok(s.trends)
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); restore() }
})

test('notifications are debounced: two polls to confirm, one per kind and queue', async () => {
  let consumers = 2
  const restore = stubBroker(() => [{ name: 'orders', vhost: '/', messages: 7, messages_ready: 7, consumers }])
  const host = mockHost({ storage: { watchlist: [{ vhost: '/', name: 'orders' }] }, results: { 'notifications.show': { delivered: true } } })
  const worker = await mountWorker(main, { host })
  try {
    await worker.request('rmq.refresh')
    consumers = 0
    await worker.request('rmq.refresh')
    assert.equal(host.callsOf('notifications.show').length, 0)
    await worker.request('rmq.refresh')
    assert.deepEqual(host.callsOf('notifications.show'), [{ title: 'RabbitMQ: orders has no consumers', body: '7 ready · vhost /' }])
    await worker.request('rmq.refresh')
    consumers = 1
    await worker.request('rmq.refresh')
    await worker.request('rmq.refresh')
    consumers = 0
    await worker.request('rmq.refresh')
    await worker.request('rmq.refresh')
    assert.equal(host.callsOf('notifications.show').length, 1)
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); restore() }
})

test('notifyWatch off keeps watched-queue notifications quiet', async () => {
  let consumers = 2
  const restore = stubBroker(() => [{ name: 'orders', vhost: '/', messages: 7, consumers }])
  const host = mockHost({ storage: { watchlist: [{ vhost: '/', name: 'orders' }] }, settings: { notifyWatch: false } })
  const worker = await mountWorker(main, { host })
  try {
    await worker.request('rmq.refresh')
    consumers = 0
    await worker.request('rmq.refresh')
    await worker.request('rmq.refresh')
    assert.equal(host.callsOf('notifications.show').length, 0)
  } finally { await worker.deactivate(); restore() }
})

test('rmq.watchlist reads and replaces the stored list, and the next poll uses it', async () => {
  const restore = stubBroker(() => [{ name: 'orders', vhost: '/', messages: 4, consumers: 1 }])
  const host = mockHost()
  const worker = await mountWorker(main, { host })
  try {
    await worker.request('rmq.refresh') // the poll started at activation
    assert.deepEqual(await worker.request('rmq.watchlist', undefined), { entries: [] })
    const answer = await worker.request('rmq.watchlist', { entries: [{ vhost: '/', name: 'orders', warnAt: 3 }, { vhost: '/', name: 'orders' }] })
    assert.deepEqual(answer, { entries: [{ vhost: '/', name: 'orders', warnAt: 3 }] })
    assert.deepEqual(host.data().storage.watchlist, [{ vhost: '/', name: 'orders', warnAt: 3 }])
    const s = await worker.request('rmq.refresh')
    assert.equal(s.watched[0].level, 'warning')
    await worker.request('rmq.watchlist', { entries: [] })
    assert.equal((await worker.request('rmq.refresh')).watched.length, 0)
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); restore() }
})
