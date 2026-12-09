import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, buildRows, emptySnapshot, errorSnapshot, summarize, MAX_HISTORY, formatCompact, formatRate, sparkline, statusBarState } from './model'
const raw = { overview: {}, nodes: [], queues: [
  { name: 'jobs', vhost: '/', messages: 20, messages_ready: 18, messages_unacknowledged: 2, consumers: 0, arguments: {'x-dead-letter-routing-key':'failed'} },
  { name: 'failed', vhost: '/', messages: 4 },
  { name: 'jobs.dlq', vhost: '/', messages: 5 },
  { name: 'jobs', vhost: 'other', messages: 100 }
] }
test('summarizes filtered queues, DLQs and stalled messages', () => {
  const s = summarize(raw, {...DEFAULT_CONFIG,vhost:'/'}, [], 1)
  assert.equal(s.totals.messages,29)
  assert.equal(s.totals.ready,18)
  assert.equal(s.totals.unacked,2)
  assert.deepEqual(s.queues.map(q => q.name),['jobs','jobs.dlq','failed'])
  assert.deepEqual(s.dlq,{queues:2,messages:9})
  assert.deepEqual(s.stalled,{queues:1,messages:20})
  assert.equal(summarize(raw,{...DEFAULT_CONFIG,vhost:'/',queueFilter:'^jobs$'},[],2).queueCount,1)
  assert.equal(summarize(raw,DEFAULT_CONFIG,Array.from({length:MAX_HISTORY},(_,at)=>({at,messages:0,ready:0,unacked:0})),100).history.length,MAX_HISTORY)
})
test('thresholds, alarms and status bar', () => {
  const idle = emptySnapshot(DEFAULT_CONFIG.url)
  assert.equal(statusBarState(idle).tone,'neutral')
  assert.equal(statusBarState(errorSnapshot(idle,idle.url,'offline',1)).text,'RabbitMQ down')
  const healthy = summarize(raw,{...DEFAULT_CONFIG,warnOnDlq:false},[],1)
  assert.equal(statusBarState(healthy).tone,'success')
  assert.equal(statusBarState(summarize(raw,DEFAULT_CONFIG,[],1)).tone,'warning')
  assert.equal(summarize(raw,{...DEFAULT_CONFIG,dangerAt:100},[],1).level,'danger')
  assert.equal(summarize({...raw,nodes:[{mem_alarm:true}]},DEFAULT_CONFIG,[],1).level,'danger')
  assert.equal(summarize(raw,{...DEFAULT_CONFIG,warnOnDlq:false,warnOnStalled:true},[],1).level,'warning')
})
test('formats counts, rates and history', () => {
  assert.equal(formatCompact(11319),'11.3k')
  assert.equal(formatCompact(950),'950')
  assert.equal(formatRate(1.25),'1.3/s')
  assert.equal(sparkline([0,7]),'▁█')
})

test('a named DLX routing key that repeats the queue name does not make it a DLQ', () => {
  const rows = buildRows([
    { name: 'orders.created', vhost: '/', messages: 9, arguments: { 'x-dead-letter-exchange': 'orders.dlx', 'x-dead-letter-routing-key': 'orders.created' } },
    { name: 'email.send', vhost: '/', messages: 3, arguments: { 'x-dead-letter-exchange': 'notify.dlx', 'x-dead-letter-routing-key': 'emails' } },
    { name: 'emails', vhost: '/', messages: 1 },
    { name: 'jobs', vhost: '/', messages: 2, arguments: { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'jobs.failed' } },
    { name: 'jobs.failed', vhost: '/', messages: 1 }
  ], { ...DEFAULT_CONFIG, dlqPattern: '' })
  assert.deepEqual(rows.filter(r => r.isDlq).map(r => r.name), ['jobs.failed'])
})
test('SQS rows: consumers unknown are never stalled, delayed and sqs info carried', () => {
  const info = { url: 'http://localhost:9324/123456789012/orders', arn: 'arn:aws:sqs:us-east-1:123456789012:orders', fifo: false, visibilityTimeoutSeconds: 30, retentionSeconds: 345600, delaySeconds: 0 }
  const s = summarize({ overview: {}, nodes: [], queues: [{ name: 'orders', vhost: 'us-east-1', messages: 7, messages_ready: 5, messages_unacknowledged: 2, messages_delayed: 3, sqs: info }] }, DEFAULT_CONFIG, [], 1)
  assert.deepEqual(s.stalled, { queues: 0, messages: 0 })
  assert.equal(s.queues[0].delayed, 3)
  assert.equal(s.queues[0].consumersUnknown, true)
  assert.equal(s.queues[0].sqs?.arn, info.arn)
})
