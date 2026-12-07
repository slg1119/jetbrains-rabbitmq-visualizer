import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy, jobsDetail, eventsDetail } from '../fixtures'
import type { TapMessage, TapPollResult, TapTarget } from '../protocol-tap'
import { tapTiming, disposeTaps } from './tap'

const order = (seq: number, id: string): TapMessage => ({
  seq, ts: Date.UTC(2026, 11, 4, 8, 41, 12, seq), exchange: 'events', routingKey: 'order.created', redelivered: seq === 2,
  properties: { content_type: 'application/json' }, payload: JSON.stringify({ orderId: id, total: 29.8 }), payloadEncoding: 'string', bytes: 36, truncated: false
})
const wait = (ms: number) => new Promise(r => setTimeout(r, ms))
/** Lets time pass the way Orca draws: renders flush every few ms instead of only at the end. */
async function live(view: { settled: () => Promise<void> }, ms: number) {
  for (const end = Date.now() + ms; Date.now() < end;) { await wait(10); await view.settled() }
}

function broker(settings: Record<string, boolean> = {}) {
  const log: string[] = []
  const starts: TapTarget[] = []
  const batches: TapPollResult[] = [
    { messages: [order(1, 'ord_7f3k29'), order(2, 'ord_7f3k2a')], dropped: 0, active: true },
    { messages: [order(3, 'ord_7f3k2b')], dropped: 4, active: true }
  ]
  const host = mockHost({
    settings,
    requests: {
      'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail, 'rmq.exchange': () => eventsDetail,
      'rmq.list': () => ({ kind: 'exchanges', rows: [eventsDetail] }),
      'rmq.tap.start': (input: TapTarget) => { starts.push(input); log.push('start'); return { tapId: 'ab12cd34', queue: 'orca.tap.ab12cd34', bindings: 1 } },
      'rmq.tap.poll': () => { log.push('poll'); return batches.shift() ?? { messages: [], dropped: 0, active: true } },
      'rmq.tap.stop': () => { log.push('stop'); return { ok: true } }
    } as never
  })
  return { host, log, starts }
}

async function openJobs(view: Awaited<ReturnType<typeof mount>>) {
  await view.select({ label: 'RabbitMQ views' }, 'queues')
  await view.activateRow({ label: 'Queues' }, '/|jobs')
}

test('the Live tap section starts, polls into a newest-first feed, filters, expands and stops when closed', async () => {
  tapTiming.pollMs = 20; tapTiming.staleMs = 5000
  const { host, log, starts } = broker()
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.toggle({ label: 'Live tap' })
    assert.ok(view.find({ text: /consumers are not affected/ }))
    await view.press({ type: 'Button', text: 'Start' })
    assert.deepEqual(starts, [{ vhost: '/', queue: 'jobs' }])
    assert.ok(view.find({ text: 'Copying 1 binding into orca.tap.ab12cd34.' }))
    await live(view, 120)
    assert.deepEqual(view.rowsOf({ label: 'Live tap feed' }), ['3', '2', '1'], 'newest on top')
    assert.ok(view.find({ type: 'Badge', text: 'live · 3 msgs · dropped 4' }))
    await view.type({ label: 'Filter feed' }, 'ord_7f3k2a')
    assert.deepEqual(view.rowsOf({ label: 'Live tap feed' }), ['2'])
    await view.selectRows({ label: 'Live tap feed' }, ['2'])
    assert.ok(view.find({ label: 'Message #2' }))
    assert.ok(view.find({ type: 'CodeView' }))
    await view.press({ type: 'Button', text: 'Pause' })
    assert.ok(view.find({ type: 'Badge', text: /^paused/ }))
    await view.toggle({ label: 'Live tap' })
    await view.settled()
    assert.equal(log.filter(x => x === 'stop').length, 1)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await disposeTaps(); await view.unmount() }
})

test('leaving the detail stops the tap; Stop stops it; an exchange tap sends the routing key', async () => {
  tapTiming.pollMs = 20; tapTiming.staleMs = 60
  const { host, log, starts } = broker()
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.toggle({ label: 'Live tap' })
    await view.press({ type: 'Button', text: 'Start' })
    await view.press({ text: '← Queues' })
    await live(view, 300)
    assert.equal(log.filter(x => x === 'stop').length, 1, 'a section no longer drawn stops its tap')

    await view.select({ label: 'RabbitMQ views' }, 'exchanges')
    await view.activateRow({ label: 'exchanges' }, '["/","events"]')
    await view.toggle({ label: 'Live tap' })
    await view.type({ label: 'Routing key' }, 'order.*')
    await view.press({ type: 'Button', text: 'Start' })
    assert.deepEqual(starts.at(-1), { vhost: '/', exchange: 'events', routingKey: 'order.*' })
    await view.press({ type: 'Button', text: 'Stop' })
    assert.equal(log.filter(x => x === 'stop').length, 2)
    assert.ok(view.find({ type: 'Button', text: 'Start' }))
    assert.deepEqual(view.errors, [])
  } finally { tapTiming.staleMs = 5000; await disposeTaps(); await view.unmount() }
})

test('read-only mode disables Live tap with a reason', async () => {
  const { host, log } = broker({ readOnly: true })
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.toggle({ label: 'Live tap' })
    assert.ok(view.find({ text: /Read-only mode is on/ }))
    assert.equal(view.find({ type: 'Button', text: 'Start' })?.disabled, true)
    assert.deepEqual(log, [])
  } finally { await view.unmount() }
})

test('an open tap with no traffic keeps running, also while the panel is hidden', async () => {
  tapTiming.pollMs = 20; tapTiming.staleMs = 100
  const { host, log } = broker()
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.toggle({ label: 'Live tap' })
    await view.press({ type: 'Button', text: 'Start' })
    await live(view, 400)
    assert.equal(log.filter(x => x === 'stop').length, 0, 'visible, no traffic')
    view.setVisible(false)
    await live(view, 400)
    assert.equal(log.filter(x => x === 'stop').length, 0, 'hidden')
    assert.ok(log.filter(x => x === 'poll').length >= 10)
  } finally { tapTiming.staleMs = 5000; await disposeTaps(); await view.unmount() }
})
