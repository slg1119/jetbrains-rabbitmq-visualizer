import { DEFAULT_CONFIG, emptySnapshot, errorSnapshot, summarize } from './model'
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
