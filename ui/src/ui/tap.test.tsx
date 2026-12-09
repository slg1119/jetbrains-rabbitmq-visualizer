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
  await view.select({ label: 'Queue Visualizer views' }, 'queues')
  await view.press({type:'Button',text:'jobs'})
}

test('the Live tap section starts, polls into a newest-first feed, filters, expands and stops when closed', async () => {
  tapTiming.pollMs = 20; tapTiming.staleMs = 5000
  const { host, log, starts } = broker()
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.press({label:'Queue actions'})
    await view.press({text:'Live tap'})
    await view.toggle({ label: 'Live tap' })
    assert.ok(view.find({ text: /consumers are not affected/ }))
    await view.press({ type: 'Button', text: 'Start' })
    assert.deepEqual(starts, [{ vhost: '/', queue: 'jobs' }])
    assert.ok(view.find({ text: 'Copying 1 binding into orca.tap.ab12cd34.' }))
    await live(view, 120)
    assert.deepEqual(view.findAll({ text: /ord_7f3k2[9ab]/ }).map(n => n.text?.match(/ord_7f3k2[9ab]/)?.[0]), ['ord_7f3k2b', 'ord_7f3k2a', 'ord_7f3k29'], 'newest on top')
    assert.ok(view.find({ type: 'Badge', text: 'live · 3 msgs · dropped 4' }))
    await view.type({ label: 'Filter feed' }, 'ord_7f3k2a')
    assert.ok(view.find({ text: /ord_7f3k2a/ }))
    assert.ok(!view.find({ text: /ord_7f3k2b/ }))
    assert.ok(!view.find({ text: /ord_7f3k29/ }))
    await view.press({ type: 'Button', text: 'order.created' })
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
    await view.press({label:'Queue actions'})
    await view.press({text:'Live tap'})
    await view.toggle({ label: 'Live tap' })
    await view.press({ type: 'Button', text: 'Start' })
    await view.press({ text: 'Queues' })
    await live(view, 300)
    assert.equal(log.filter(x => x === 'stop').length, 1, 'a section no longer drawn stops its tap')

    await view.select({ label: 'Queue Visualizer views' }, 'exchanges')
    await view.press({ text: 'events' })
    await view.toggle({ label: 'Live tap' })
    await view.type({ label: 'Routing key' }, 'order.*')
    await view.press({ type: 'Button', text: 'Start' })
    assert.deepEqual(starts.at(-1), { vhost: '/', exchange: 'events', routingKey: 'order.*' })
    assert.ok(!view.find({ type: 'Collapsible', label: 'Live tap' }), 'running exchange tap displays the feed directly')
    await view.press({ label: 'Tap actions' })
    assert.ok(view.find({ type: 'Button', text: 'Export JSON' }))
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
    await view.press({label:'Queue information'})
    await view.press({text:'Live tap'})
    await view.toggle({ label: 'Live tap' })
    assert.ok(view.find({ text: /Read-only mode is on/ }))
    assert.equal(view.find({ type: 'Button', text: 'Start' })?.disabled, true)
    assert.deepEqual(log, [])
  } finally { await view.unmount() }
})

test('an open tap with no traffic keeps running, also while the panel is hidden', async () => {
  // staleMs leaves room for a slow render on a busy machine; each window still spans several stale periods.
  tapTiming.pollMs = 20; tapTiming.staleMs = 250
  const { host, log } = broker()
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.press({label:'Queue actions'})
    await view.press({text:'Live tap'})
    await view.toggle({ label: 'Live tap' })
    await view.press({ type: 'Button', text: 'Start' })
    await live(view, 800)
    assert.equal(log.filter(x => x === 'stop').length, 0, 'visible, no traffic')
    view.setVisible(false)
    await live(view, 800)
    assert.equal(log.filter(x => x === 'stop').length, 0, 'hidden')
    assert.ok(log.filter(x => x === 'poll').length >= 10)
  } finally { tapTiming.staleMs = 5000; await disposeTaps(); await view.unmount() }
})

test('a queue fed only by the default exchange offers the firehose, which starts only after a confirm', async () => {
  tapTiming.pollMs = 20; tapTiming.staleMs = 5000
  const starts: TapTarget[] = []
  const host = mockHost({
    requests: {
      'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail,
      'rmq.tap.start': (input: TapTarget) => {
        starts.push(input)
        if (input.mode !== 'firehose') throw Object.assign(new Error('Queue "jobs" only receives messages published straight to it through the default exchange, which accepts no extra bindings, so they cannot be copied. Read it with Get messages instead, have producers publish through a named exchange bound to the queue (the tap then works), or use firehose mode, which turns on tracing for this vhost while the tap runs.'), { code: 'unsupported' })
        return { tapId: 'fh000001', queue: 'orca.tap.fh000001', bindings: 1 }
      },
      'rmq.tap.poll': () => ({ messages: [], dropped: 0, active: true }),
      'rmq.tap.stop': () => ({ ok: true })
    } as never
  })
  const view = await mount(panel, { host })
  try {
    await openJobs(view)
    await view.press({label:'Queue actions'})
    await view.press({text:'Live tap'})
    await view.toggle({ label: 'Live tap' })
    assert.equal(view.find({ text: 'Start with firehose…' }), null)
    await view.press({ type: 'Button', text: 'Start' })
    assert.ok(view.find({ text: /use firehose mode/ }))
    await view.press({ type: 'Button', text: 'Start with firehose…' })
    assert.equal(starts.length, 1, 'the first press only asks for confirmation')
    await view.press({ type: 'Button', text: 'Turn on tracing for / and start' })
    assert.deepEqual(starts[1], { vhost: '/', queue: 'jobs', mode: 'firehose', confirmFirehose: true })
    assert.ok(view.find({ text: /Firehose: tracing is on for vhost \/ until you stop/ }))
    assert.equal(view.find({ text: 'Start with firehose…' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await disposeTaps(); await view.unmount() }
})
