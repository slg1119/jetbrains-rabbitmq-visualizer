import { assert, test } from 'orca/testing'
import { connectionRow, channelRow, exchangeRow, vhostRow, queueDetail, exchangeDetail } from './console-model'
test('normalizes monitoring rows and missing counters',()=>{
  assert.equal(connectionRow({peer_host:'localhost',peer_port:5672,client_properties:{product:'client'}}).peer,'localhost:5672')
  assert.equal(connectionRow({client_properties:{product:'client'}}).client,'client')
  assert.equal(channelRow({message_stats:{publish_details:{rate:1.5}}}).publishRate,1.5)
  assert.equal(channelRow({}).unacked,0)
  assert.equal(exchangeRow({name:'',durable:true}).name,'')
  assert.equal(exchangeRow({durable:true}).durable,true)
  assert.equal(vhostRow({messages:12}).messages,12)
})
test('normalizes consumer and binding details',()=>{
  const q=queueDetail({name:'jobs',consumer_details:[{consumer_tag:'tag',channel_details:{name:'ch'},ack_required:true,prefetch_count:4}],message_stats:{ack_details:{rate:2}}},[{source:'ex',routing_key:'jobs'}])
  assert.equal(q.consumerList[0].channel,'ch')
  assert.equal(q.consumerList[0].prefetch,4)
  assert.equal(q.ackRate,2)
  assert.equal(q.bindings[0].routingKey,'jobs')
  assert.deepEqual(exchangeDetail({},[]).bindings,[])
})
