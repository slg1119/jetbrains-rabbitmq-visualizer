import { Badge, Heading, KeyValue, Stack, Table, Text } from 'orca'
import type { QueueDetail, ExchangeDetail } from '../console-model'
import { formatBytes, formatRate } from '../model'
import { LiveTap } from './tap'
const exchangeName = (name: string) => name || '(AMQP default)'
function Bindings({bindings}: {bindings: QueueDetail['bindings']}) {
  return <Stack gap="xs"><Heading level={2}>Bindings</Heading><Table label="Bindings" columns={[
    {key:'source',label:'Source'}, {key:'destination',label:'Destination'}, {key:'routingKey',label:'Routing key'}, {key:'arguments',label:'Arguments',hideBelow:'md'}
  ]} rows={bindings.map((b,i)=>({key:String(i),cells:{source:exchangeName(b.source),destination:b.destination,routingKey:b.routingKey,arguments:JSON.stringify(b.arguments)}}))} emptyText="No bindings."/></Stack>
}
export function QueueDetails({detail:d}: {detail:QueueDetail}) {
  return <Stack gap="md">
    <Heading level={2}>{d.name}</Heading><Text muted>{d.vhost} · {d.type} <Badge>{d.state || 'Unknown'}</Badge></Text>
    <KeyValue items={[
      {label:'Messages',value:d.messages},{label:'Ready',value:d.ready},{label:'Unacked',value:d.unacked},{label:'Consumers',value:d.consumers},
      {label:'Publish',value:formatRate(d.publishRate)},{label:'Deliver',value:formatRate(d.deliverRate)},{label:'Ack',value:formatRate(d.ackRate)},{label:'Redeliver',value:formatRate(d.redeliverRate)},
      {label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Exclusive',value:d.exclusive},{label:'Node',value:d.node},
      {label:'Memory',value:formatBytes(d.memory)},{label:'Idle since',value:d.idleSince || '—'},{label:'Policy',value:d.policy || '—'},{label:'Arguments',value:JSON.stringify(d.arguments)}
    ]}/>
    <Heading level={2}>Consumers</Heading><Table label="Consumers" columns={[{key:'tag',label:'Tag'},{key:'channel',label:'Channel'},{key:'ackRequired',label:'Ack required'},{key:'prefetch',label:'Prefetch'}]} rows={d.consumerList.map((c,i)=>({key:String(i),cells:c}))} emptyText="No consumers."/>
    <Bindings bindings={d.bindings}/>
    <LiveTap kind="queue" vhost={d.vhost} name={d.name}/>
  </Stack>
}
export function ExchangeDetails({detail:d}: {detail:ExchangeDetail}) {
  return <Stack gap="md"><Heading level={2}>{exchangeName(d.name)}</Heading><KeyValue items={[
    {label:'Vhost',value:d.vhost},{label:'Type',value:d.type},{label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Internal',value:d.internal},
    {label:'In',value:formatRate(d.inRate)},{label:'Out',value:formatRate(d.outRate)},{label:'Arguments',value:JSON.stringify(d.arguments)}
  ]}/><Bindings bindings={d.bindings}/><LiveTap kind="exchange" vhost={d.vhost} name={d.name} exchangeType={d.type}/></Stack>
}
