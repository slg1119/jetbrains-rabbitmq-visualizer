import { SQS_CAPABILITIES } from './broker/provider'
import { DEFAULT_CONFIG, emptySnapshot, errorSnapshot, summarize } from './model'
import type { LinksResult } from './protocol-links'
const raw = { overview: {cluster_name:'rabbit@local',rabbitmq_version:'4.2'}, nodes:[{name:'rabbit@local',running:true,mem_used:130000000,mem_limit:500000000,disk_free:8000000000}], queues: [
  {name:'jobs',vhost:'/',messages:35,messages_ready:30,messages_unacknowledged:5,consumers:2},
  {name:'emails',vhost:'/',messages:8,messages_ready:8,consumers:1}
]}
export const loading = emptySnapshot(DEFAULT_CONFIG.url)
export const healthy = summarize(raw,DEFAULT_CONFIG,[],Date.now())
export const warning = summarize({...raw,queues:[...raw.queues,{name:'jobs.dlq',messages:20},{name:'backlog',messages:1500}]},DEFAULT_CONFIG,healthy.history,Date.now())
export const down = errorSnapshot(loading,loading.url,'Authentication failed (401)',Date.now())

import { queueDetail, exchangeDetail, connectionRow } from './console-model'
export const jobsDetail = queueDetail({name:'jobs',vhost:'/',type:'classic',state:'running',messages:35,consumers:1,consumer_details:[{consumer_tag:'worker-1',channel_details:{name:'channel-1'},ack_required:true,prefetch_count:10}]},[{source:'events',destination:'jobs',destination_type:'queue',routing_key:'jobs',properties_key:'jobs'}])
export const eventsDetail = exchangeDetail({name:'events',vhost:'/',type:'topic',durable:true},[{source:'events',destination:'jobs',destination_type:'queue',routing_key:'jobs',properties_key:'jobs'}])
export const connections = {kind:'connections' as const,rows:[connectionRow({name:'local connection',user:'guest',vhost:'/',channels:1,state:'running'})]}

export const links: LinksResult = {
  shovels: { available: true, rows: [
    { name: 'archive-orders', vhost: '/', type: 'dynamic', state: 'running', node: 'rabbit@shop-a',
      source: 'queue orders.created', destination: 'exchange archive (orders.created) @ west.example', timestamp: new Date(Date.now() - 7200000).toISOString() },
    { name: 'copy-payments', vhost: '/', type: 'static', state: 'running', node: 'rabbit@shop-b',
      source: 'queue payments.capture', destination: 'queue payments.audit', timestamp: new Date(Date.now() - 1800000).toISOString() },
    { name: 'retry-orders', vhost: '/', type: 'dynamic', state: 'terminated', node: 'rabbit@shop-a',
      source: 'queue orders.retry', destination: 'queue orders.created', reason: 'Destination queue is unavailable.', timestamp: new Date(Date.now() - 90000).toISOString() }
  ] },
  federation: { available: true, rows: [
    { upstream: 'east', vhost: '/', type: 'exchange', target: 'orders', status: 'running', uri: 'east.example',
      node: 'rabbit@shop-b', timestamp: new Date(Date.now() - 3600000).toISOString() }
  ] }
}

const region = "us-east-1"
const account = "123456789012"
const sqsUrl = "https://sqs.us-east-1.example"
const sqsQueues = [
  { name: "orders", ready: 18, dlq: "orders-dlq" },
  { name: "orders-dlq", ready: 12, sources: ["orders"] },
  { name: "payments.fifo", ready: 4, delayed: 3 },
  { name: "emails", ready: 0 }
].map(({ name, ready, dlq, sources, delayed }) => ({
  name, vhost: region, state: "running", messages: ready, messages_ready: ready, messages_delayed: delayed,
  arguments: dlq ? { "x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq } : {},
  sqs: {
    url: `${sqsUrl}/${account}/${name}`, arn: `arn:aws:sqs:${region}:${account}:${name}`, fifo: name.endsWith(".fifo"),
    visibilityTimeoutSeconds: 30, retentionSeconds: 345600, delaySeconds: 0,
    ...(dlq ? { deadLetterQueue: dlq, maxReceiveCount: 5 } : {}), ...(sources ? { sourceQueues: sources } : {})
  }
}))

export const sqsSnapshot = {
  ...summarize({ overview: {}, queues: sqsQueues, nodes: [] }, { ...DEFAULT_CONFIG, url: sqsUrl }, [], Date.now()),
  broker: "sqs",
  capabilities: SQS_CAPABILITIES,
  profile: { id: "sqs-demo", kind: "saved", name: "SQS demo", url: sqsUrl, region, vhost: region, username: "", readOnly: false, pinned: false, detected: null }
} satisfies import("./model").Snapshot & { profile: { region: string } }

export const sqsQueueDetail = (name: string) => {
  const q = sqsQueues.find(row => row.name === name)
  if (!q) throw new Error(`Unknown fixture queue: ${name}`)
  return { ...queueDetail(q, []), sqs: q.sqs }
}
