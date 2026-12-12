import { assert, mockHost, mount, test, hostError } from 'orca/testing'
import * as panel from './panel'
import { healthy, down, warning } from './fixtures'
import { DEFAULT_CONFIG, summarize } from './model'
test('renders stats and filters queues', async () => {
  const view = await mount(panel,{host:mockHost({requests:{'rmq.snapshot':()=>healthy,'rmq.refresh':()=>healthy}})})
  try {
    assert.equal(view.find({text:'43'})?.text,'43')
    assert.ok(view.find({text:'messages waiting'}))
    await view.select({label:'Queue Visualizer views'},'queues')
    assert.ok(view.find({type:'Button',text:'jobs'}))
    assert.ok(view.find({type:'Button',text:'emails'}))
    await view.type({label:'Filter queues'},'jobs',{replace:true})
    assert.ok(view.find({type:'Button',text:'jobs'}))
    assert.equal(view.find({type:'Button',text:'emails'}),null)
    assert.deepEqual(view.errors,[])
    assert.deepEqual(view.refusals,[])
  } finally { await view.unmount() }
})
test('renders connection error', async () => {
  const view = await mount(panel,{host:mockHost({requests:{'rmq.snapshot':()=>down}})})
  try {
    assert.equal(view.summary().includes('Callout danger "Connection failed"'),true)
    assert.deepEqual(view.errors,[])
    assert.deepEqual(view.refusals,[])
  } finally { await view.unmount() }
})

import {loading,jobsDetail,eventsDetail,connections} from './fixtures'
const pause = (ms:number)=>new Promise(resolve=>setTimeout(resolve,ms))
test('recovers from idle snapshot and pauses refresh when off or hidden',async()=>{
  let refreshes=0,lists=0
  const view=await mount(panel,{host:mockHost({requests:{
    'rmq.snapshot':()=>loading,
    'rmq.refresh':()=>{refreshes++;return healthy},
    'rmq.list':()=>{lists++;return connections}
  }}),persisted:{plugin:{refreshInterval:'2'}}})
  try {
    assert.equal(view.find({text:'Loading'})?.text,'Loading')
    await pause(2300);await view.settled()
    assert.equal(view.find({text:'43'})?.text,'43')
    assert.ok(view.find({text:'messages waiting'}))
    assert.equal(refreshes>0,true)
    await view.select({label:'Queue Visualizer views'},'connections')
    const before=lists
    await pause(2300);await view.settled()
    assert.equal(lists>before,true)
    await view.setVisible(false)
    const hidden=lists
    await pause(2300)
    assert.equal(lists,hidden)
    await view.setVisible(true)
    await pause(400);await view.settled()
    assert.equal(lists>hidden,true)
    await view.press({text:'⋯'})
    await view.press({text:'Auto refresh off'})
    const off=lists
    await pause(2300)
    assert.equal(lists,off)
    assert.deepEqual(view.errors,[])
    assert.deepEqual(view.refusals,[])
  } finally {await view.unmount()}
})
test('queue and exchange detail navigation',async()=>{
  const view=await mount(panel,{host:mockHost({requests:{
    'rmq.snapshot':()=>healthy,'rmq.refresh':()=>healthy,'rmq.queue':()=>jobsDetail,'rmq.exchange':()=>eventsDetail,
    'rmq.list':()=>({kind:'exchanges',rows:[eventsDetail]})
  }})})
  try {
    await view.select({label:'Queue Visualizer views'},'queues')
    await view.press({type:'Button',text:'jobs'})
    await view.press({label:'Queue actions'})
    await view.press({type:'Button',text:'Consumers'})
    assert.ok(view.find({text:/Prefetch/}))
    assert.equal(view.valueOf({label:'Queue sections'}), 'consumers')
    await view.select({label:'Queue sections'},'bindings')
    assert.ok(view.find({text:'Bindings'}))
    await view.press({text:'Queues'})
    assert.ok(view.find({type:'Button',text:'jobs'}))
    assert.ok(view.find({type:'Button',text:'emails'}))
    await view.select({label:'Queue Visualizer views'},'exchanges')
    await view.press({text:'events'})
    assert.ok(view.find({text:'Bindings'}))
    assert.ok(view.find({text:'jobs'}))
    await view.press({text:'Exchanges'})
    assert.ok(view.find({text:'events'}))
    assert.deepEqual(view.errors,[])
    assert.deepEqual(view.refusals,[])
  } finally {await view.unmount()}
})

import type { PublishRequest } from './actions'
const queueHost = (extra: Record<string, (input: never) => unknown> = {}, settings: Record<string, string | number | boolean> = {}) => mockHost({
  settings,
  requests: { 'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail, ...extra } as never
})
async function openJobs(view: Awaited<ReturnType<typeof mount>>) {
  await view.select({ label: 'Queue Visualizer views' }, 'queues')
  await view.press({type:'Button',text:'jobs'})
}

test('publishes a message from the queue detail', async () => {
  const sent: PublishRequest[] = []
  const view = await mount(panel, { host: queueHost({ 'rmq.publish': (input: PublishRequest) => { sent.push(input); return { sent: input.repeat ?? 1, routed: input.repeat ?? 1, unrouted: 0 } } }) })
  try {
    await openJobs(view)
    await view.press({text:'Publish'})
    await view.toggle({ label: 'Delivery mode: persistent' })
    await view.type({ label: 'Headers' }, 'tenant=acme\nattempt=2\nurgent=true')
    await view.type({ label: 'Properties' }, 'content_type=application/json\ncorrelation_id=c-1\npriority=3')
    await view.type({ label: 'Payload' }, '{"id":1}')
    await view.press({ type: 'Button', text: 'Publish message' })
    assert.deepEqual(sent, [{
      vhost: '/', exchange: '', routingKey: 'jobs', payload: '{"id":1}', payloadEncoding: 'string', persistent: true, repeat: 1,
      contentType: 'application/json', headers: { tenant: 'acme', attempt: 2, urgent: true }, properties: { correlation_id: 'c-1', priority: 3 }
    }])
    assert.ok(view.find({ text: 'Message published.' }))
    await view.type({ label: 'Repeat' }, '3', { replace: true })
    await view.press({ type: 'Button', text: 'Publish message' })
    assert.equal(sent[1].repeat, 3)
    assert.ok(view.find({ text: 'Published 3 messages.' }))
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('publish form warns on invalid JSON, blocks bad input and shows errors inline', async () => {
  const view = await mount(panel, { host: queueHost({ 'rmq.publish': () => { throw hostError('invalid_params', 'Publish failed: not found') } }) })
  try {
    await openJobs(view)
    await view.press({text:'Publish'})
    await view.type({ label: 'Properties' }, 'content_type=application/json')
    await view.type({ label: 'Payload' }, 'not json')
    assert.ok(view.find({ text: /payload is not valid JSON/ }))
    assert.equal(view.find({ type: 'Button', text: 'Publish message' })?.disabled, false)
    await view.type({ label: 'Repeat' }, '500', { replace: true })
    assert.equal(view.find({ type: 'Button', text: 'Publish message' })?.disabled, true)
    await view.type({ label: 'Repeat' }, '1', { replace: true })
    await view.type({ label: 'Payload' }, 'hello', { replace: true })
    await view.press({ type: 'Button', text: 'Publish message' })
    assert.ok(view.find({ text: 'Publish failed: not found' }))
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('purge needs two presses and delete returns to the list', async () => {
  let purges = 0
  const deletes: unknown[] = []
  const view = await mount(panel, { host: queueHost({ 'rmq.purge': () => { purges++; return { ok: true } }, 'rmq.deleteQueue': (input: never) => { deletes.push(input); return { ok: true } } }) })
  try {
    await openJobs(view)
    await view.press({text:'Purge…'})
    await view.press({ type: 'Button', text: 'Purge messages' })
    assert.equal(purges, 0)
    assert.ok(view.find({ type: 'Button', text: 'Confirm purge of 35 messages' }))
    await view.press({ type: 'Button', text: 'Cancel' })
    assert.equal(view.find({ text: 'Confirm purge of 35 messages' }), null)
    await view.press({ type: 'Button', text: 'Purge messages' })
    await view.press({ type: 'Button', text: 'Confirm purge of 35 messages' })
    assert.equal(purges, 1)
    await view.press({label:'Queue actions'})
    await view.press({text:'Delete queue'})
    await view.toggle({ label: 'If empty' })
    await view.press({ type: 'Button', text: 'Delete queue' })
    assert.equal(deletes.length, 0)
    await view.press({ type: 'Button', text: 'Confirm delete jobs' })
    assert.deepEqual(deletes, [{ vhost: '/', queue: 'jobs', ifEmpty: true, ifUnused: false }])
    assert.ok(view.find({type:'Button',text:'jobs'}))
    assert.ok(view.find({type:'Button',text:'emails'}))
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('get messages renders payloads and remaining count', async () => {
  const peeks: unknown[] = []
  const view = await mount(panel, { host: queueHost({ 'rmq.peek': (input: never) => {
    peeks.push(input)
    return { remaining: 35, messages: [{ payload: '{"id":7,"ok":true}', encoding: 'string', bytes: 18, redelivered: true, exchange: '', routingKey: 'jobs', properties: { delivery_mode: 2 }, remaining: 34 }] }
  } }) })
  try {
    await openJobs(view)
    await view.press({text:'Peek'})
    await view.type({ label: 'Messages' }, '1', { replace: true })
    await view.press({ label: 'Increase message count' })
    await view.press({ label: 'Decrease message count' })
    await view.press({ label: 'Increase message count' })
    await view.press({ type: 'Button', text: 'Get messages' })
    assert.deepEqual(peeks, [{ vhost: '/', queue: 'jobs', count: 2, requeue: true }])
    await view.press({label:'Queue actions'})
    await view.press({text:'Search / export'})
    assert.ok(view.find({ text: 'Queue messages remaining: 35' }))
    const code = view.find({ type: 'CodeView' })
    assert.equal(code?.props.code, '{\n  "id": 7,\n  "ok": true\n}')
    assert.equal(code?.props.language, 'json')
    assert.ok(view.find({ type:'CodeView', label:'Message 1 payload' }))
    assert.ok(view.find({ type:'Button', text:'Copy' }))
    assert.ok(view.find({ text:'(default) → jobs' }))
    assert.ok(view.find({ text:'delivery_mode' }))
    await view.press({text:'Ack'})
    assert.ok(view.find({ text: /Destructive/ }))
    await view.press({ type: 'Button', text: 'Get messages' })
    assert.equal((peeks[1] as { requeue: boolean }).requeue, false)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('readOnly hides every mutating control', async () => {
  const view = await mount(panel, { host: queueHost({ 'rmq.list': () => connections }, { readOnly: true }) })
  try {
    await openJobs(view)
    await view.press({label:'Queue information'})
    await view.press({type:'Button',text:'Consumers'})
    assert.ok(view.find({text:/Prefetch/}))
    for (const text of ['Publish message', 'Get message(s)', 'Purge messages', 'Delete queue']) assert.equal(view.find({ text }), null, text)
    assert.equal(view.find({ label: 'Danger zone' }), null)
    await view.press({ text: 'Queues' })
    assert.equal(view.find({ label: 'Add queue' }), null)
    await view.select({label:'Queue Visualizer views'},'connections')
    assert.ok(view.find({ text: 'local connection' }))
    assert.equal(view.find({ text: 'Close connection' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('connections: selecting a row offers a two-step close; add queue declares', async () => {
  const closed: unknown[] = [], declared: unknown[] = []
  const view = await mount(panel, { host: queueHost({
    'rmq.list': () => connections,
    'rmq.closeConnection': (input: never) => { closed.push(input); return { ok: true } },
    'rmq.declareQueue': (input: never) => { declared.push(input); return { ok: true } }
  }) })
  try {
    await view.select({label:'Queue Visualizer views'},'connections')
    await view.press({ text: 'local connection' })
    await view.press({ type: 'Button', text: 'Close connection' })
    assert.equal(closed.length, 0)
    await view.press({ type: 'Button', text: 'Confirm close local connection' })
    assert.deepEqual(closed, [{ name: 'local connection' }])
    await view.select({ label: 'Queue Visualizer views' }, 'queues')
    await view.press({ type: 'Button', text: 'Add queue' })
    await view.type({ label: 'Name' }, 'new-queue')
    await view.toggle({ label: 'Durable' })
    await view.type({ label: 'Arguments' }, 'x-max-length=10')
    await view.press({ type: 'Button', text: 'Add queue' })
    assert.deepEqual(declared, [{ vhost: '/', name: 'new-queue', durable: false, autoDelete: false, arguments: { 'x-max-length': 10 } }])
    assert.ok(view.find({ text: 'Queue "new-queue" added.' }))
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('auto refresh keeps drafts and never gets messages', async () => {
  let peeks = 0, queueLoads = 0
  const view = await mount(panel, { host: queueHost({ 'rmq.queue': () => { queueLoads++; return jobsDetail }, 'rmq.peek': () => { peeks++; return { messages: [], remaining: 0 } } }), persisted: { plugin: { refreshInterval: '2' } } })
  try {
    await openJobs(view)
    await view.press({text:'Publish'})
    await view.type({ label: 'Payload' }, 'draft text')
    await view.select({ label: 'Queue sections' }, 'rates')
    const before = queueLoads
    await pause(2300); await view.settled()
    assert.equal(queueLoads > before, true)
    assert.equal(peeks, 0)
    assert.equal(view.valueOf({ label: 'Payload' }), 'draft text')
    assert.equal(view.valueOf({ label: 'Queue sections' }), 'rates')
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})


test('host navigation opens queue and exchange details and updates persisted tab', async () => {
  const requests: unknown[] = []
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy,
    'rmq.queue': input => { requests.push(input); return jobsDetail },
    'rmq.exchange': input => { requests.push(input); return eventsDetail }
  } }) })
  try {
    await view.post('rmq.navigate', { tab: 'queues', queue: { vhost: '/', name: 'jobs' } })
    assert.equal(view.valueOf({ label: 'Queue Visualizer views' }), 'queues')
    await view.press({label:'Queue actions'})
    await view.press({type:'Button',text:'Consumers'})
    assert.ok(view.find({text:/Prefetch/}))
    await view.post('rmq.navigate', { tab: 'exchanges', exchange: { vhost: '/', name: 'events' } })
    assert.equal(view.valueOf({ label: 'Queue Visualizer views' }), 'exchanges')
    assert.deepEqual(requests, [{ vhost: '/', name: 'jobs' }, { vhost: '/', name: 'events' }])
    await view.post('rmq.navigate', { tab: 'overview' })
    assert.equal(view.persisted.plugin.activeTab, 'overview')
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})


test('overview alert and queue row navigation use their explicit queue targets', async () => {
  const calls: unknown[] = []
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => warning, 'rmq.refresh': () => warning,
    'rmq.queue': input => { calls.push(input); return jobsDetail }
  } }) })
  try {
    await view.press({ text: 'Redrive' })
    assert.equal(view.valueOf({ label: 'Queue Visualizer views' }), 'queues')
    assert.deepEqual(calls[0], { vhost: '/', name: 'jobs.dlq' })
    await view.select({ label: 'Queue Visualizer views' }, 'overview')
    await view.press({ type: 'Button', text: 'jobs' })
    assert.deepEqual(calls[1], { vhost: '/', name: 'jobs' })
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('overview expands the first three alerts locally and keeps the hidden queue target', async () => {
  const snapshot = summarize({ overview: {}, nodes: [], queues: [
    { name: 'orders', messages: 200, consumers: 1 },
    { name: 'billing', messages: 100, consumers: 1 },
    { name: 'orders.dlq', vhost: 'shop', messages: 12 }
  ] }, { ...DEFAULT_CONFIG, warnAt: 50 }, [], Date.now())
  const calls: unknown[] = []
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => snapshot, 'rmq.refresh': () => snapshot,
    'rmq.queue': input => { calls.push(input); return jobsDetail }
  } }) })
  try {
    for (const text of ['In', 'Out', 'Unacked', 'Consumers', 'Needs attention', 'Queues by depth']) assert.ok(view.find({ text }), text)
    const actions = () => view.findAll({ type: 'Button', text: /^(Redrive|Open|Peek)$/ }).map(n => n.text)
    assert.deepEqual(actions(), ['Redrive', 'Open', 'Open'])
    const persisted = { ...view.persisted.plugin }
    await view.press({ text: 'Show 1 more' })
    assert.deepEqual(actions(), ['Redrive', 'Open', 'Open', 'Peek'])
    assert.deepEqual(view.persisted.plugin, persisted)
    await view.press({ text: 'Show less' })
    assert.deepEqual(actions(), ['Redrive', 'Open', 'Open'])
    await view.press({ text: 'Show 1 more' })
    await view.press({ text: 'Peek' })
    assert.deepEqual(calls[0], { vhost: 'shop', name: 'orders.dlq' })
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('overview and filtered queues use the same message scale for depth and threshold', async () => {
  const snapshot = summarize({ overview: {}, nodes: [], queues: [
    { name: 'large', messages: 200 }, { name: 'small', messages: 100 }
  ] }, { ...DEFAULT_CONFIG, warnAt: 50 }, [], Date.now())
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => snapshot, 'rmq.refresh': () => snapshot
  } }) })
  try {
    const levels = (label: string) => view.findAll({ type: 'Progress', label }).map(n => n.props.value)
    assert.deepEqual(levels('Queue depth'), [100, 50])
    assert.deepEqual(levels('Threshold'), [25, 25])
    await view.select({ label: 'Queue Visualizer views' }, 'queues')
    await view.type({ label: 'Filter queues' }, 'small', { replace: true })
    assert.deepEqual(levels('Queue depth'), [50])
    assert.deepEqual(levels('Threshold'), [25])
    assert.ok(view.find({ text: '1 of 2 queues' }))
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('queue chips filter and sort menu preserves hide empty', async () => {
  const s = {...warning, queues:[...warning.queues,{...healthy.queues[0],key:'/|idle',name:'idle.shop',messages:0,ready:0,unacked:0,consumers:0,publishRate:0,deliverRate:0}]}
  const view=await mount(panel,{host:mockHost({requests:{'rmq.snapshot':()=>s,'rmq.refresh':()=>s}})})
  try {
    await view.select({label:'Queue Visualizer views'},'queues')
    await view.press({text:'DLQ 1'})
    assert.ok(view.find({type:'Button',text:'jobs.dlq'}))
    assert.equal(view.find({type:'Button',text:'jobs'}),null)
    await view.press({text:'Idle 1'})
    assert.ok(view.find({type:'Button',text:'idle.shop'}))
    await view.press({text:'All 5'})
    await view.press({text:'Sort: depth'})
    await view.press({text:'name ↑'})
    assert.ok(view.find({text:'Sort: name'}))
    await view.press({text:'Sort: name'})
    await view.press({text:'Hide empty'})
    assert.equal(view.find({type:'Button',text:'idle.shop'}),null)
    assert.deepEqual(view.errors,[])
  } finally { await view.unmount() }
})

test('exchange chips and search keep built-in exchanges accessible', async () => {
  const view = await mount(panel, { host: queueHost({
    'rmq.list': () => ({ kind: 'exchanges', rows: [{ ...eventsDetail, inRate: 5 }, { ...eventsDetail, name: 'amq.topic', inRate: 3 }, { ...eventsDetail, name: 'shop.orders', type: 'direct', inRate: 20 }] })
  }) })
  try {
    await view.select({ label: 'Queue Visualizer views' }, 'exchanges')
    assert.ok(view.find({ text: 'shop.orders' }))
    assert.deepEqual(view.findAll({type:'Button',text:/^(shop\.orders|events)$/}).map(n=>n.text), ['shop.orders','events'], 'highest incoming rate first')
    assert.equal(view.find({ text: 'amq.topic' }), null)
    await view.press({ text: 'Built-in 1' })
    assert.ok(view.find({ text: 'amq.topic' }))
    assert.equal(view.find({ text: 'shop.orders' }), null)
    await view.press({ text: 'All 2' })
    await view.type({ label: 'Filter exchanges' }, 'shop', { replace: true })
    assert.ok(view.find({ text: 'shop.orders' }))
    assert.equal(view.find({ text: 'events' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('find in code is available only when host advertises findUsages', async () => {
  const calls: unknown[] = []
  const view = await mount(panel, { host: queueHost({
    'ide.capabilities': () => ({ capabilities: ['navigate', 'findUsages'] }),
    'ide.findUsages': input => { calls.push(input); return {} }
  }) })
  try {
    await openJobs(view)
    await view.press({label:'Queue actions'})
    await view.press({text:'Find in code'})
    assert.deepEqual(calls, [{name:'jobs'}])
  } finally { await view.unmount() }
})

test('queue shape drift observes JSON peeks without background fetching', async () => {
  let batches = 0
  const view = await mount(panel, { host: queueHost({ 'rmq.peek': () => ({
    remaining: 35, messages: Array.from({length:20}, () => ({
      payload: batches === 0 ? '{"id":1}' : '{"id":1,"coupon":null}', encoding:'string', bytes:25,
      redelivered:false, exchange:'', routingKey:'jobs', properties:{}, remaining:35
    }))
  }) }) })
  try {
    await openJobs(view)
    assert.equal(view.find({text:'Find in code'}), null)
    await view.press({text:'Peek'})
    await view.press({text:'Get messages'})
    assert.equal(view.find({text:'shape changed'}), null)
    batches++
    await view.press({text:'Get messages'})
    assert.ok(view.find({text:'shape changed'}))
  } finally { await view.unmount() }
})

test('header connection sheet opens password controls and returns to the active tab', async () => {
  const view = await mount(panel,{host:mockHost({requests:{'rmq.snapshot':()=>healthy,'rmq.refresh':()=>healthy}})})
  try {
    assert.equal(view.find({label:'Password'}),null)
    await view.press({text:'⋯'})
    await view.press({text:'Connection settings'})
    assert.ok(view.find({label:'Password'}))
    assert.ok(view.find({text:'Save password'}))
    assert.ok(view.find({text:'Clear'}))
    await view.press({text:'← Back to panel'})
    assert.equal(view.find({label:'Password'}),null)
    assert.ok(view.find({text:'43'}))
    assert.ok(view.find({text:'messages waiting'}))
    assert.deepEqual(view.errors,[])
    assert.deepEqual(view.refusals,[])
  } finally { await view.unmount() }
})

test('exchange form validates and sends the declared fields', async () => {
  const calls: unknown[] = []
  const view = await mount(panel, { host: queueHost({
    'rmq.list': () => ({ kind: 'exchanges', rows: [eventsDetail] }),
    'rmq.declareExchange': input => { calls.push(input); return { ok: true } }
  }) })
  try {
    await view.select({ label: 'Queue Visualizer views' }, 'exchanges')
    await view.press({ text: 'Add exchange' })
    assert.equal(view.find({ text: 'Name must be a non-empty string.' }), null)
    assert.ok(!view.find({ label: 'Name' })?.props.invalid)
    await view.press({ type: 'Button', text: 'Add exchange' })
    assert.equal(calls.length, 0)
    assert.ok(view.find({ text: 'Name must be a non-empty string.' }))
    assert.equal(view.find({ label: 'Name' })?.props.invalid, true)
    await view.press({ type: 'Button', text: 'Cancel' })
    await view.press({ text: 'Add exchange' })
    assert.equal(view.find({ text: 'Name must be a non-empty string.' }), null)
    await view.type({ label: 'Name' }, 'amq.reserved')
    assert.ok(view.find({ text: 'Exchange names starting with amq. are reserved.' }))
    await view.type({ label: 'Name' }, '한'.repeat(86), { replace: true })
    assert.ok(view.find({ text: 'Exchange name must be at most 255 UTF-8 bytes.' }))
    await view.type({ label: 'Name' }, 'new exchange', { replace: true })
    await view.select({ label: 'Type' }, 'headers')
    await view.press({ type: 'Button', text: 'Add exchange' })
    assert.deepEqual(calls, [{ vhost: '/', name: 'new exchange', type: 'headers', durable: true, autoDelete: false, internal: false }])
  } finally { await view.unmount() }
})
test('exchange detail supports bind, unbind, delete and optional find in code', async () => {
  const calls: unknown[] = []
  const view = await mount(panel, { host: queueHost({
    'rmq.list': () => ({ kind: 'exchanges', rows: [eventsDetail] }),
    'rmq.exchange': () => eventsDetail,
    'rmq.bind': input => { calls.push(input); return { ok: true } },
    'rmq.unbind': input => { calls.push(input); return { ok: true } },
    'rmq.deleteExchange': input => { calls.push(input); return { ok: true } },
    'ide.capabilities': () => ({ capabilities: ['findUsages'] }),
    'ide.findUsages': input => { calls.push(input); return {} }
  }) })
  try {
    await view.select({ label: 'Queue Visualizer views' }, 'exchanges')
    await view.press({ text: 'events' })
    await view.press({ label: 'Exchange actions' })
    await view.press({ text: 'Find in code' })
    assert.deepEqual(calls.shift(), { name: 'events' })
    await view.press({ text: 'Add binding' })
    assert.equal(view.find({ text: 'Destination must be non-empty.' }), null)
    assert.ok(!view.find({ label: 'Destination name' })?.props.invalid)
    await view.type({ label: 'Arguments' }, 'invalid line')
    assert.ok(view.find({ text: 'Line 1: expected key=value' }))
    assert.equal(view.find({ text: 'Destination must be non-empty.' }), null)
    assert.ok(!view.find({ label: 'Destination name' })?.props.invalid)
    await view.press({ type: 'Button', text: 'Add binding' })
    assert.equal(calls.length, 0)
    assert.ok(view.find({ text: 'Destination must be non-empty.' }))
    assert.equal(view.find({ label: 'Destination name' })?.props.invalid, true)
    await view.select({ label: 'Destination type' }, 'exchange')
    await view.type({ label: 'Destination name' }, 'other')
    await view.type({ label: 'Arguments' }, 'match=true', { replace: true })
    await view.press({ type: 'Button', text: 'Add binding' })
    assert.deepEqual(calls.shift(), { vhost: '/', source: 'events', destination: 'other', destinationType: 'exchange', routingKey: '', arguments: { match: true } })
    await view.press({ type: 'Button', text: 'Cancel' })
    await view.press({ text: 'Unbind' })
    assert.equal(calls.length, 0)
    await view.press({ text: 'Confirm unbind' })
    assert.deepEqual(calls.shift(), { vhost: '/', source: 'events', destination: 'jobs', destinationType: 'queue', propertiesKey: 'jobs' })
    await view.press({ label: 'Exchange actions' })
    await view.press({ text: 'Delete exchange' })
    assert.equal(calls.length, 0)
    assert.equal(view.find({ label: 'Only if unused' })?.props.checked, true)
    assert.equal(view.findAll({ type: 'Button', text: 'Cancel' }).length, 1)
    assert.equal(view.find({ type: 'Button', text: 'Close' }), null)
    assert.equal(view.find({ text: 'Confirm delete events' }), null)
    await view.press({ text: 'Delete events' })
    assert.equal(calls.length, 0)
    assert.equal(view.findAll({ type: 'Button', text: 'Cancel' }).length, 1)
    await view.press({ type: 'Button', text: 'Cancel' })
    assert.equal(view.find({ label: 'Only if unused' }), null)
    assert.equal(view.find({ text: 'Confirm delete events' }), null)
    await view.press({ label: 'Exchange actions' })
    await view.press({ text: 'Delete exchange' })
    assert.equal(view.find({ text: 'Confirm delete events' }), null)
    await view.press({ text: 'Delete events' })
    assert.equal(calls.length, 0)
    await view.press({ text: 'Confirm delete events' })
    assert.deepEqual(calls.shift(), { vhost: '/', name: 'events', ifUnused: true })
  } finally { await view.unmount() }
})
test('read only hides topology mutations and exchange find in code requires capability', async () => {
  for (const readOnly of [true, false]) {
    const view = await mount(panel, { host: queueHost({
      'rmq.list': () => ({ kind: 'exchanges', rows: [eventsDetail] }),
      'rmq.exchange': () => eventsDetail
    }, { readOnly }) })
    try {
      await view.select({ label: 'Queue Visualizer views' }, 'exchanges')
      if (readOnly) assert.equal(view.find({ text: 'Add exchange' }), null)
      await view.press({ text: 'events' })
      if (readOnly) {
        assert.equal(view.find({ label: 'Exchange actions' }), null)
        assert.equal(view.find({ text: 'Unbind' }), null)
        assert.equal(view.find({ text: 'Add binding' }), null)
      } else {
        await view.press({ label: 'Exchange actions' })
        assert.equal(view.find({ text: 'Find in code' }), null)
      }
    } finally { await view.unmount() }
  }
})

test('queue binding form sends its source and default bindings cannot be unbound', async () => {
  const calls: unknown[] = []
  const defaultBinding = { ...jobsDetail.bindings[0], source: '', propertiesKey: 'jobs' }
  const view = await mount(panel, { host: queueHost({
    'rmq.queue': () => ({ ...jobsDetail, bindings: [defaultBinding] }),
    'rmq.bind': input => { calls.push(input); return { ok: true } }
  }) })
  try {
    await openJobs(view)
    await view.select({ label: 'Queue sections' }, 'bindings')
    assert.equal(view.find({ text: 'Unbind' }), null)
    await view.press({ text: 'Add binding' })
    const sourceError = 'Source exchange must be non-empty and not the default exchange.'
    assert.equal(view.find({ text: sourceError }), null)
    assert.ok(!view.find({ label: 'Source exchange' })?.props.invalid)
    await view.type({ label: 'Source exchange' }, 'amq.default')
    assert.ok(view.find({ text: sourceError }))
    assert.equal(view.find({ label: 'Source exchange' })?.props.invalid, true)
    await view.type({ label: 'Source exchange' }, 'other', { replace: true })
    await view.type({ label: 'Routing key' }, 'hello')
    await view.type({ label: 'Arguments' }, 'count=2')
    await view.press({ type: 'Button', text: 'Add binding' })
    assert.deepEqual(calls, [{ vhost: '/', source: 'other', destination: 'jobs', destinationType: 'queue', routingKey: 'hello', arguments: { count: 2 } }])
    assert.deepEqual(view.persisted.plugin.selectedQueue, { vhost: '/', name: 'jobs' })
  } finally { await view.unmount() }
})
test('reserved and default exchanges cannot be deleted', async () => {
  for (const name of ['', 'amq.topic']) {
    const detail = { ...eventsDetail, name }
    const view = await mount(panel, { host: queueHost({
      'rmq.exchange': () => detail,
      'ide.capabilities': () => ({ capabilities: ['findUsages'] })
    }) })
    try {
      await view.post('rmq.navigate', { tab: 'exchanges', exchange: { vhost: '/', name } })
      await view.press({ label: 'Exchange actions' })
      assert.equal(view.find({ text: 'Delete exchange' }), null)
      if (!name) assert.equal(view.find({ text: 'Add binding' }), null)
    } finally { await view.unmount() }
  }
})

import { sqsSnapshot, sqsQueueDetail } from './fixtures'

const sqsHost = (extra: NonNullable<Parameters<typeof mockHost>[0]>['requests'] = {}) => mockHost({ requests: {
  'rmq.snapshot': () => sqsSnapshot, 'rmq.refresh': () => sqsSnapshot,
  'rmq.queue': ({ name }) => sqsQueueDetail(name), ...extra
} })
async function openSqs(view: Awaited<ReturnType<typeof mount>>, queue: string) {
  await view.select({ label: 'Queue Visualizer views' }, 'queues')
  await view.press({ type: 'Button', text: queue })
}

test('SQS falls back from a hidden tab and shows queue metadata', async () => {
  const view = await mount(panel, { host: sqsHost(), persisted: { plugin: { activeTab: 'flow' } } })
  try {
    assert.equal(view.valueOf({ label: 'Queue Visualizer views' }), 'overview')
    assert.ok(view.find({ text: 'Amazon SQS · us-east-1' }))
    assert.ok(view.find({ text: '—' }))
    assert.ok(view.find({ text: 'FIFO' }))
    assert.ok(view.find({ text: 'delayed 3' }))
    for (const name of ['Flow', 'Topology', 'Exchanges', 'Connections', 'Channels', 'Cluster', 'Admin']) {
      assert.equal(view.find({ text: name }), null)
    }
    await view.select({ label: 'Queue Visualizer views' }, 'queues')
    assert.ok(view.find({ text: /— consumers/ }))
    assert.ok(view.find({ text: 'FIFO' }))
    assert.ok(view.find({ text: 'delayed 3' }))
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

import type { PeekRequest } from './actions'

test('SQS shows queue settings and requires confirmation before a guarded peek', async () => {
  const events: (string | PeekRequest)[] = []
  const view = await mount(panel, { host: sqsHost({
    'rmq.peekGuard': ({ queue }) => { events.push(queue); return { blocked: true, maxReceiveCount: 5, deadLetterQueue: 'orders-dlq' } },
    'rmq.peek': input => {
      events.push(input)
      return { remaining: 17, messages: [{ payload: '{}', encoding: 'string', bytes: 2, remaining: 17, redelivered: true, routingKey: 'orders', exchange: '', properties: { sqs: { messageId: 'demo', receiveCount: 2, sentAt: 1760000000000 } } }] }
    }
  }) })
  try {
    await openSqs(view, 'orders')
    assert.equal(view.valueOf({ label: 'Queue sections' }), 'messages')
    await view.select({ label: 'Queue sections' }, 'settings')
    assert.ok(view.find({ text: 'Visibility timeout' }))
    assert.ok(view.find({ text: 'orders-dlq' }))
    assert.equal(view.find({ text: 'Bindings' }), null)
    await view.press({ text: 'Get messages' })
    assert.equal(view.valueOf({ label: 'Queue sections' }), 'messages')
    assert.deepEqual(events, ['orders'])
    assert.ok(view.find({ text: 'Peeking counts as a receive: after 5 receives SQS moves messages to orders-dlq.' }))
    await view.press({ text: 'Confirm peek' })
    assert.deepEqual(events, ['orders', { vhost: 'us-east-1', queue: 'orders', count: 1, requeue: true, force: true }])
    assert.ok(view.find({ text: 'receive count' }))
    assert.ok(view.find({ text: 'sent' }))
    assert.equal(view.find({ text: 'redelivered' }), null)
  } finally { await view.unmount() }
})

import type { RedriveRequest } from './message-tools'
import type { MoveTask } from './protocol-sqs'

test('SQS FIFO publish sends the group ID and delay', async () => {
  const sent: PublishRequest[] = []
  const view = await mount(panel, { host: sqsHost({
    'rmq.publish': input => { sent.push(input); return { sent: 1, routed: 1, unrouted: 0 } }
  }) })
  try {
    await openSqs(view, 'payments.fifo')
    await view.press({ text: 'Publish' })
    assert.ok(view.find({ label: 'Message group id' }))
    assert.equal(view.find({ label: 'Delivery mode: persistent' }), null)
    assert.equal(view.find({ label: 'Properties' }), null)
    await view.type({ label: 'Payload' }, '{"id":1}')
    await view.type({ label: 'Message group id' }, 'payments')
    await view.type({ label: 'Delay (seconds)' }, '0', { replace: true })
    await view.press({ type: 'Button', text: 'Publish message' })
    assert.deepEqual(sent[0]?.sqs, { messageGroupId: 'payments', delaySeconds: 0 })
  } finally { await view.unmount() }
})

test('SQS shows the purge cooldown after a successful purge', async () => {
  const view = await mount(panel, { host: sqsHost({ 'rmq.purge': () => ({ ok: true, cooldownMs: 24_000 }) }) })
  try {
    await openSqs(view, 'orders')
    await view.press({ text: 'Purge…' })
    await view.press({ text: 'Purge messages' })
    await view.press({ text: 'Confirm purge of 18 messages' })
    assert.ok(view.find({ text: /^Purge again in (24|23) s$/ }))
  } finally { await view.unmount() }
})

test('SQS redrive starts a task and polls until it completes', async () => {
  const sent: RedriveRequest[] = []
  let polls = 0
  let started = false
  const view = await mount(panel, { host: sqsHost({
    'rmq.redrive': input => {
      sent.push(input)
      started = true
      return { method: 'move-task', taskHandle: 'demo-task', moved: 0, failed: 0, returned: 0 }
    },
    'rmq.moveTasks': ({ queue }) => {
      if (!started) return { tasks: [] }
      polls++
      const task: MoveTask = { sourceQueue: queue, taskHandle: 'demo-task', startedAt: 1760000000000,
        status: polls > 1 ? 'COMPLETED' : 'RUNNING', moved: polls > 1 ? 12 : 3, toMove: 12 }
      return { tasks: [task] }
    }
  }) })
  try {
    await openSqs(view, 'orders-dlq')
    assert.ok(view.find({ text: 'Redrive' }))
    assert.equal(view.valueOf({ label: 'Destination queue' }), '@source')
    assert.equal(view.find({ text: /Strip x-death/ }), null)
    await view.type({ label: 'Max messages per second' }, '25')
    await view.press({ text: 'Start redrive' })
    await view.press({ text: 'Confirm redrive' })
    assert.deepEqual(sent, [{ vhost: 'us-east-1', from: 'orders-dlq', to: '', count: 'all', stripXDeath: false, maxPerSecond: 25 }])
    assert.ok(view.find({ text: /3 \/ 12/ }))
    await pause(3200)
    await view.settled()
    assert.equal(polls, 2)
    assert.ok(view.find({ text: /12 \/ 12/ }))
  } finally { await view.unmount() }
})

test('SQS purge shows the worker cooldown refusal', async () => {
  const message = 'Purge is allowed once every 60 s; try again in 42 s.'
  const view = await mount(panel, { host: sqsHost({ 'rmq.purge': () => { throw hostError('invalid_params', message) } }) })
  try {
    await openSqs(view, 'orders')
    await view.press({ text: 'Purge…' })
    await view.press({ text: 'Purge messages' })
    await view.press({ text: 'Confirm purge of 18 messages' })
    assert.ok(view.summary().some(line => line.includes(message)))
    assert.equal(view.find({ text: /^Purge again in (42|41) s$/ })?.disabled, true)
  } finally { await view.unmount() }
})

test('SQS cancels a running move task only after confirmation', async () => {
  let handle: string | undefined
  const view = await mount(panel, { host: sqsHost({
    'rmq.moveTasks': ({ queue }) => ({
      tasks: [{ sourceQueue: queue, taskHandle: 'running-demo', startedAt: 1760000000000,
        status: handle ? 'CANCELLED' : 'RUNNING', moved: 3, toMove: 12 }]
    }),
    'rmq.moveTask.cancel': input => { handle = input.taskHandle; return { moved: 3 } }
  }) })
  try {
    await openSqs(view, 'orders-dlq')
    await view.press({ text: 'Cancel task' })
    assert.equal(handle, undefined)
    await view.press({ text: 'Confirm cancel task' })
    assert.equal(handle, 'running-demo')
    assert.ok(view.find({ text: /CANCELLED · 3 \/ 12/ }))
  } finally { await view.unmount() }
})

import type { MfaCodeRequest } from './protocol-sqs'

test('SQS MFA prompt returns a six-digit response or null on cancel', async () => {
  const answers: MfaCodeRequest[] = []
  const view = await mount(panel, { host: sqsHost({ 'rmq.mfaCode': input => { answers.push(input); return { ok: true } } }) })
  try {
    const prompt = { requestId: 'demo', profile: 'SQS demo', serial: 'arn:aws:iam::123456789012:mfa/demo' }
    await view.post('rmq.mfaRequired', prompt)
    await view.type({ label: 'MFA code' }, '01234')
    assert.equal(view.find({ text: 'Submit code' })?.disabled, true)
    await view.type({ label: 'MFA code' }, '5')
    await view.press({ text: 'Submit code' })
    await view.post('rmq.mfaRequired', { ...prompt, requestId: 'second' })
    await view.press({ text: 'Cancel MFA' })
    assert.deepEqual(answers, [{ requestId: 'demo', code: '012345' }, { requestId: 'second', code: null }])
  } finally { await view.unmount() }
})

test('detail tabs reset on navigation and the inline Get uses the queue draft', async () => {
  const calls: unknown[] = []
  const view = await mount(panel, { host: queueHost({
    'rmq.queue': ({name}: {name: string}) => ({...jobsDetail, name, arguments: {'x-message-ttl': 7000}}),
    'rmq.peek': input => { calls.push(input); return { messages: [], remaining: 0 } }
  }) })
  const sections = { label: 'Queue sections' }
  try {
    await openJobs(view)
    assert.equal(view.valueOf(sections), 'messages')
    await view.type({label:'Messages'}, '2', {replace:true})
    await view.select(sections, 'arguments')
    assert.ok(view.find({ text: 'x-message-ttl' }))
    assert.ok(view.find({ text: '7 s' }))
    assert.equal(view.find({ type:'Button', text:'Peek' }), null)
    await view.select(sections, 'rates')
    assert.ok(view.find({ text: 'Collecting samples…' }))
    await view.post('rmq.navigate', { tab: 'queues', queue: { vhost: '/', name: 'emails' } })
    assert.equal(view.valueOf(sections), 'messages')
    await view.post('rmq.navigate', { tab: 'queues', queue: { vhost: '/', name: 'jobs' } })
    assert.equal(view.valueOf(sections), 'messages')
    assert.deepEqual(calls, [])
    await view.press({ type: 'Button', text: 'Get message(s)' })
    assert.deepEqual(calls, [{ vhost: '/', queue: 'jobs', count: 2, requeue: true }])
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('exchange tabs publish only on writable non-internal exchanges', async () => {
  const sent: PublishRequest[] = []
  const view = await mount(panel, { host: queueHost({
    'rmq.exchange': ({name}: {name: string}) => ({ ...eventsDetail, name, internal: name === 'internal' }),
    'rmq.publish': (input: PublishRequest) => { sent.push(input); return { sent: 1, routed: 1, unrouted: 0 } }
  }) })
  const sections = { label: 'Exchange sections' }
  try {
    await view.post('rmq.navigate', { tab: 'exchanges', exchange: { vhost: '/', name: 'events' } })
    assert.equal(view.valueOf(sections), 'bindings')
    await view.select(sections, 'publish')
    await view.type({ label: 'Routing key' }, 'job.created')
    await view.type({ label: 'Payload' }, 'hello')
    await view.press({ type: 'Button', text: 'Publish message' })
    assert.equal(sent.length, 1)
    assert.equal(sent[0].exchange, 'events')
    assert.equal(sent[0].routingKey, 'job.created')
    await view.post('rmq.navigate', { tab: 'exchanges', exchange: { vhost: '/', name: 'internal' } })
    assert.equal(view.valueOf(sections), 'bindings')
    assert.ok(view.find({ text: 'Internal exchanges do not accept published messages.' }))
    assert.equal(view.find({ label: 'Publish message' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})
