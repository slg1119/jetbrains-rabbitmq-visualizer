import { assert, mockHost, mount, test } from 'orca/testing'
import { Button } from 'orca'
import { loadReplayText, PublishFromFile, setupReplay } from './replay'
import type { ReplayRequest } from '../protocol-replay'
import type { StreamBrowseRequest } from '../protocol-stream'
import * as panel from '../panel'
import { healthy, jobsDetail } from '../fixtures'

const file = JSON.stringify({ messages: [{ payload: 'shop', routingKey: 'orders.created' }, {payload:'paid',routingKey:'orders.paid'}] })

test('file replay validates, confirms and forces queue routing keys', async () => {
  const requests: ReplayRequest[] = []
  const view = await mount({ setup(ctx) { ctx.subscriptions.push(setupReplay()) }, default: () => <>
    <Button onPress={() => loadReplayText('/', '', 'jobs', 'bad')}>Invalid file</Button>
    <Button onPress={() => loadReplayText('/', '', 'jobs', file)}>Load file</Button>
    <PublishFromFile vhost="/" exchange="" queue="jobs" onDone={() => {}}/>
  </> }, { host: mockHost({requests: {'rmq.replay': input => {requests.push(input);return {sent:2,routed:1,unrouted:1}}}}) })
  try {
    await view.press({text:'Invalid file'})
    assert.ok(view.find({text:/invalid JSON/}))
    await view.press({text:'Load file'})
    assert.ok(view.find({text:/2 messages · first routing key orders.created/}))
    await view.select({label:'Rate (messages per second)'},'10')
    await view.press({text:'Publish 2 messages'})
    assert.equal(requests.length,0)
    await view.press({text:'Cancel'})
    await view.press({text:'Publish 2 messages'})
    await view.press({text:'Confirm publish 2 messages'})
    assert.deepEqual(requests,[{vhost:'/',exchange:'',ratePerSecond:10,messages:[{payload:'shop',payloadEncoding:'string',routingKey:'jobs'},{payload:'paid',payloadEncoding:'string',routingKey:'jobs'}]}])
    assert.ok(view.find({text:'Sent 2 · routed 1 · unrouted 1'}))
  } finally {await view.unmount()}
})

test('exchange replay keeps routing keys by default', async () => {
  const requests: ReplayRequest[] = []
  const view = await mount({ default: () => <>
    <Button onPress={() => loadReplayText('/', 'orders', undefined, file)}>Load file</Button>
    <PublishFromFile vhost="/" exchange="orders" onDone={() => {}}/>
  </> }, { host: mockHost({requests: {'rmq.replay': input => {requests.push(input);return {sent:2,routed:2,unrouted:0}}}}) })
  try {
    await view.press({text:'Load file'})
    await view.press({text:'Publish 2 messages'})
    await view.press({text:'Confirm publish 2 messages'})
    assert.deepEqual(requests[0].messages.map(m=>m.routingKey),['orders.created','orders.paid'])
  } finally {await view.unmount()}
})

test('stream browse reads offsets and loads the next page; Peek hidden on stream detail', async () => {
  const requests: StreamBrowseRequest[] = []
  const view = await mount(panel,{host:mockHost({requests:{
    'rmq.snapshot':()=>healthy,'rmq.refresh':()=>healthy,'rmq.queue':()=>({...jobsDetail,type:'stream'}),
    'rmq.streamBrowse':input=>{requests.push(input);const offset=typeof input.offset==='number'?input.offset:7;return {messages:[{offset,payload:'{"id":7}',encoding:'string',bytes:8,redelivered:false,exchange:'orders',routingKey:'orders.created',properties:{timestamp:1700000000},remaining:0}],nextOffset:offset+1}}
  }})})
  try {
    await view.select({label:'Queue Visualizer views'},'queues')
    await view.press({type:'Button',text:'jobs'})
    assert.equal(view.find({type:'Button',text:'Peek'}),null)
    assert.ok(view.find({text:/Get messages is not supported/}))
    await view.press({text:'Last'})
    await view.select({label:'Count'},'50')
    await view.press({text:'Read'})
    await view.press({text:'Offset 7'})
    assert.ok(view.find({label:'Message payload'}))
    await view.press({text:'Load more'})
    assert.ok(view.find({text:'Offset 8'}))
    await view.type({label:'Offset number'},'42')
    await view.press({text:'Read'})
    assert.deepEqual(requests,[{vhost:'/',queue:'jobs',offset:'last',count:50},{vhost:'/',queue:'jobs',offset:8,count:50},{vhost:'/',queue:'jobs',offset:42,count:50}])
  } finally {await view.unmount()}
})
