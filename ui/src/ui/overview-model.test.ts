import { assert, test } from 'orca/testing'
import { healthy, warning } from '../fixtures'
import { appendQueueHistory, drainText, attentionItems, emptyQueueHistory, heroSummary, queueThreshold } from './overview-model'
import { DEFAULT_CONFIG, summarize } from '../model'

test('hero summary follows health level and only recent history', () => {
  assert.equal(heroSummary(healthy).status, 'All quiet')
  assert.equal(heroSummary(healthy).headline, '43 messages waiting')
  const summary = heroSummary(warning, [{at: warning.fetchedAt - 120_000,messages: 43,ready: 43,unacked:0}])
  assert.equal(summary.status, 'Backlog growing')
  assert.equal(summary.tone, 'warning')
  assert.ok(summary.headline.includes('up 1,520'))
  const critical = heroSummary({...warning,level:'danger', reasons:['Memory alarm on rabbit@local']})
  assert.equal(critical.headline, 'Memory alarm on rabbit@local')
  assert.equal(critical.tone,'danger')
})

test('attention items carry explicit queue addresses and biggest DLQ summary', () => {
  const s = summarize({overview:{},nodes:[],queues:[
    {name:'orders',vhost:'/',messages:80,consumers:1},
    {name:'orders.dlq',vhost:'shop',messages:19},
    {name:'email.dlq',vhost:'/',messages:3}
  ]}, {...DEFAULT_CONFIG,warnAt:50}, [], 1000)
  const items = attentionItems(s)
  assert.deepEqual(items.map(a=>a.action), [
    {kind:'redrive',label:'Redrive',vhost:'shop',queue:'orders.dlq'},
    {kind:'open',label:'Open',vhost:'/',queue:'orders'},
    {kind:'peek',label:'Peek',vhost:'shop',queue:'orders.dlq'},
    {kind:'peek',label:'Peek',vhost:'/',queue:'email.dlq'}
  ])
  assert.equal(queueThreshold(s,s.queues[0]),50)
  assert.deepEqual(attentionItems(healthy),[])
})

test('queue history retains 60 samples, deduplicates timestamps and resets per profile', () => {
  let h = emptyQueueHistory()
  for (let i=0;i<65;i++) h=appendQueueHistory(h,{...healthy,fetchedAt:i,queues:[{...healthy.queues[0],messages:i}]})
  assert.equal(h.queues['/|jobs'].length,60)
  assert.equal(h.queues['/|jobs'][0].messages,5)
  assert.equal(appendQueueHistory(h,{...healthy,fetchedAt:64}),h)
  const switched=appendQueueHistory(h,{...healthy,url:'http://fictional-broker',fetchedAt:65})
  assert.deepEqual(switched.queues['/|jobs'].map(p=>p.messages),[35])
})

test('queue history records depth and rates for drain estimates', () => {
  let h = emptyQueueHistory()
  const q = healthy.queues[0]
  for (let i=0;i<3;i++) h=appendQueueHistory(h,{...healthy,fetchedAt:60_000*i,queues:[{...q,messages:35-i*10,ready:30-i*10,unacked:5,publishRate:0,deliverRate:1/6}]})
  const samples=h.queues[q.key]
  assert.deepEqual(samples.map(p=>[p.t,p.ready,p.unacked,p.deliverRate]),[[0,30,5,1/6],[60_000,20,5,1/6],[120_000,10,5,1/6]])
  assert.equal(drainText(samples,120_000),'empty in ~2 min')
  assert.equal(drainText(samples.slice(0,1),0),'')
})

test('SQS without CloudWatch rates does not claim consumers keep pace', () => {
  const sqs = { ...warning, broker: 'sqs' as const, totals: { ...warning.totals, publishRate: 0, deliverRate: 0 }, capabilities: undefined }
  assert.equal(heroSummary({ ...sqs, dlq: { queues: 1, messages: 12 } }).detail, '12 sit in dead-letter queues.')
  assert.equal(heroSummary({ ...sqs, level: 'ok', dlq: { queues: 0, messages: 0 } }).detail, 'No messages in dead-letter queues.')
  assert.ok(heroSummary({ ...warning, dlq: { queues: 1, messages: 12 } }).detail.startsWith('Consumers keep pace') || heroSummary({ ...warning, dlq: { queues: 1, messages: 12 } }).detail.startsWith('Incoming'))
})
