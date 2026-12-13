import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy, jobsDetail } from '../fixtures'
import type { PeekResult } from '../actions'

const result: PeekResult = { remaining: 2, messages: ['{"id":1}', '{"id":2}', 'plain text'].map((payload, i) => ({
  payload, encoding: 'string', bytes: payload.length, redelivered: false, exchange: '', routingKey: 'jobs', properties: i === 0 ? { message_id: 'demo' } : {}, remaining: 2-i
})) }

async function openMessages(view: Awaited<ReturnType<typeof mount>>) {
  await view.select({ label: 'Queue Visualizer views' }, 'queues')
  await view.press({ type: 'Button', text: 'jobs' })
  await view.press({ text: 'Peek' })
  await view.press({ type: 'Button', text: 'Get messages' })
}

test('editor controls follow capabilities, compare original positions and reset on fetch', async () => {
  const opened: unknown[] = [], compared: unknown[] = []
  let fail = false
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail,
    'rmq.peek': () => result,
    'ide.capabilities': () => ({ capabilities: ['openMessage', 'diffMessages'] }),
    'ide.openMessage': (input: unknown) => { if (fail) throw new Error('host failure'); opened.push(input); return {} },
    'ide.diffMessages': (input: unknown) => { compared.push(input); return {} }
  } }) })
  try {
    await openMessages(view)
    const opens = () => view.findAll({ type: 'Button', text: 'Open in editor' })
    const compares = () => view.findAll({ type: 'Button', text: 'Compare' })
    assert.equal(opens().length, 3)
    assert.equal(compares().length, 3)
    assert.equal(view.find({ type: 'Button', text: 'Save as .rmq' }), null)
    await view.press(opens()[0])
    assert.deepEqual(opened, [{title:'jobs #1 demo', content:'{\n  "id": 1\n}', language:'json'}])
    await view.press(compares()[0])
    assert.ok(view.find({text:'Comparing'}))
    assert.ok(view.find({type:'Button',text:'Cancel'}))
    assert.equal(compared.length,0)
    await view.press(view.findAll({type:'Button',text:'Compare with #1'})[0])
    assert.deepEqual(compared, [{left:{title:'jobs #1 demo',content:'{\n  "id": 1\n}'}, right:{title:'jobs #2',content:'{\n  "id": 2\n}'}, language:'json'}])
    assert.equal(view.find({text:'Comparing'}),null)
    await view.press(compares()[0])
    await view.press(view.findAll({type:'Button',text:'Compare with #1'})[1])
    assert.deepEqual(compared[1], {left:{title:'jobs #1 demo',content:'{\n  "id": 1\n}'}, right:{title:'jobs #3',content:'plain text'},language:'text'})
    await view.press(compares()[0])
    await view.press({type:'Button',text:'Cancel'})
    assert.equal(compares().length,3)
    await view.press(compares()[0])
    await view.press({type:'Button',text:'Get messages'})
    assert.equal(compares().length,3)
    fail = true
    await view.press(opens()[0])
    assert.ok(view.find({text:'Could not open the editor.'}))
    assert.deepEqual(view.errors,[])
  } finally { await view.unmount() }
})

test('no editor capabilities means no editor controls', async () => {
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail,
    'rmq.peek': () => result, 'ide.capabilities': () => ({ capabilities: [] })
  } }) })
  try {
    await openMessages(view)
    assert.equal(view.find({type:'Button',text:'Open in editor'}),null)
    assert.equal(view.find({type:'Button',text:'Compare'}),null)
    assert.equal(view.find({ type: 'Button', text: 'Save as .rmq' }), null)
    assert.equal(view.findAll({type:'CodeView'}).length,3)
  } finally { await view.unmount() }
})

test('saveRmq alone saves the original filtered message with the viewed vhost and reports the project path', async () => {
  const vhost = '/orders'
  const snapshot = { ...healthy, queues: healthy.queues.map(q => ({ ...q, vhost })) }
  const message = {
    ...result.messages[1], redelivered: true, exchange: 'orders', routingKey: 'orders.created',
    properties: { message_id: 'demo-2', headers: { source: 'demo' } }
  }
  const saved: unknown[] = []
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => snapshot, 'rmq.refresh': () => snapshot, 'rmq.queue': () => ({ ...jobsDetail, vhost }),
    'rmq.peek': () => ({ remaining: 1, messages: [result.messages[0], message] }),
    'ide.capabilities': () => ({ capabilities: ['saveRmq'] }),
    'ide.saveRmq': input => {
      saved.push(input)
      if (saved.length > 1) throw new Error('host failure')
      return { path: 'fixtures/orders.created.rmq' }
    }
  } }) })
  try {
    await openMessages(view)
    assert.equal(view.find({ type: 'Button', text: 'Open in editor' }), null)
    assert.equal(view.find({ type: 'Button', text: 'Compare' }), null)
    await view.press({ label: 'Queue actions' })
    await view.press({ text: 'Search / export' })
    await view.type({ label: 'Filter messages' }, '"id":2')
    const save = { type: 'Button', text: 'Save as .rmq' }
    assert.equal(view.findAll(save).length, 1)
    await view.press(save)
    assert.deepEqual(saved, [{ title: 'jobs #2 demo-2', vhost, queue: 'jobs', message }])
    assert.ok(view.find({ text: 'Saved to fixtures/orders.created.rmq.' }))
    await view.press(save)
    assert.ok(view.find({ text: 'Could not save the message.' }))
    assert.equal(view.find({ text: /host failure/ }), null)
    assert.equal(view.find({ text: 'Saved to fixtures/orders.created.rmq.' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('a trimmed payload cannot be saved as .rmq, but can still be opened or compared', async () => {
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail,
    'rmq.peek': () => ({ remaining: 0, messages: [{ ...result.messages[0], bytes: 8192, payloadTruncated: true }] }),
    'ide.capabilities': () => ({ capabilities: ['openMessage', 'diffMessages', 'saveRmq'] })
  } }) })
  try {
    await openMessages(view)
    const save = view.find({ type: 'Button', text: 'Save as .rmq' })
    assert.equal(save?.disabled, true)
    assert.equal(save?.props.tooltip, 'The payload was trimmed; fetch fewer messages to save it whole.')
    assert.equal(view.find({ type: 'Button', text: 'Open in editor' })?.disabled, false)
    assert.equal(view.find({ type: 'Button', text: 'Compare' })?.disabled, false)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})
