import { plugin, Heading, KeyValue, Stack, Table, Text, Collapsible } from 'orca'
import type { QueueDetail, ExchangeDetail } from '../console-model'
import { formatBytes, formatRate, formatInt } from '../model'
import { AreaChart, Badge, Button, KitBox, ListRow, SectionHeader, Stat } from './kit'
import { queueShapeDrift } from './actions'
import type { QueueSample } from './overview-model'
import { StreamBrowser } from './stream'
import { LiveTap } from './tap'
const exchangeName = (name: string) => name || '(AMQP default)'
function Bindings({bindings}: {bindings: QueueDetail['bindings']}) {
  return <Stack gap="xs"><Heading level={2}>Bindings</Heading><Table label="Bindings" columns={[
    {key:'source',label:'Source'}, {key:'destination',label:'Destination'}, {key:'routingKey',label:'Routing key'}, {key:'arguments',label:'Arguments',hideBelow:'md'}
  ]} rows={bindings.map((b,i)=>({key:String(i),cells:{source:exchangeName(b.source),destination:b.destination,routingKey:b.routingKey,arguments:JSON.stringify(b.arguments)}}))} emptyText="No bindings."/></Stack>
}
export function QueueDetails({detail:d, samples = [], threshold, findUsages = false, children}: {detail:QueueDetail; samples?: QueueSample[]; threshold?: number | null; findUsages?: boolean; children?: import('orca').OrcaNode}) {
  const drift = queueShapeDrift(d.vhost, d.name)
  const tooltip = drift ? [...drift.added.map(p=>'Added: '+p), ...drift.removed.map(p=>'Removed: '+p), ...drift.changed.map(c=>'Changed: '+(c.path || '(root)')+' ('+c.from+' → '+c.to+')')].join('\n') : undefined
  return <KitBox className="d-queue-detail" gap="md">
    <KitBox className="d-detail-summary" gap="sm">
      <KitBox className="d-detail-title" direction="row" wrap align="center" gap="xs"><Heading level={2}>{d.name}</Heading><Badge>{d.state || 'Unknown'}</Badge>{threshold != null && <Badge tone="warning">over {formatInt(threshold)}</Badge>}{drift && <Badge tone="warning" tooltip={tooltip}>shape changed</Badge>}</KitBox>
      <Text muted size="xs">{d.vhost} · {d.type || 'queue'} · {d.durable ? 'durable' : 'transient'}</Text>
      <KitBox className="d-detail-depth"><Text weight="semibold">{formatInt(d.messages)}</Text><Text muted size="xs">Messages</Text></KitBox>
      <KitBox columns={4} gap="sm">{[{label:'Ready',value:formatInt(d.ready)},{label:'Unacked',value:formatInt(d.unacked)},{label:'In',value:formatRate(d.publishRate)},{label:'Out',value:formatRate(d.deliverRate)}].map(s=><Stat {...s}/>)}</KitBox>
      {findUsages && <Button onPress={()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}>Find in code</Button>}
      <AreaChart height={52} series={[{label:'Queue depth',values:samples.length ? samples.map(s=>s.messages) : [d.messages],tone:threshold != null ? 'warning' : 'neutral'}]}/>
    </KitBox>
    {children}
    {d.type === 'stream' && <StreamBrowser vhost={d.vhost} queue={d.name}/>}
    <KitBox gap="xs"><SectionHeader title="Consumers" aside={String(d.consumers)}/>
    <KitBox gap="none">{d.consumerList.map(c=><ListRow title={c.tag} meta={c.channel} trailing={<Text size="xs" muted>{c.ackRequired ? 'Ack required' : 'No ack'} · Prefetch {c.prefetch}</Text>}/>)}{!d.consumerList.length && <Text muted>No consumers.</Text>}</KitBox></KitBox>
    <KitBox gap="xs"><SectionHeader title="Arguments"/>
    <KeyValue items={Object.entries(d.arguments).map(([label,value])=>({label,value:JSON.stringify(value)}))}/></KitBox>
    <Bindings bindings={d.bindings}/>
    <Collapsible title="Queue properties"><KeyValue items={[
      {label:'Ack',value:formatRate(d.ackRate)},{label:'Redeliver',value:formatRate(d.redeliverRate)},
      {label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Exclusive',value:d.exclusive},{label:'Node',value:d.node},
      {label:'Memory',value:formatBytes(d.memory)},{label:'Idle since',value:d.idleSince || '—'},{label:'Policy',value:d.policy || '—'}
    ]}/></Collapsible>
    <LiveTap kind="queue" vhost={d.vhost} name={d.name}/>
  </KitBox>
}
export function ExchangeDetails({detail:d}: {detail:ExchangeDetail}) {
  return <Stack gap="md"><Heading level={2}>{exchangeName(d.name)}</Heading><KeyValue items={[
    {label:'Vhost',value:d.vhost},{label:'Type',value:d.type},{label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Internal',value:d.internal},
    {label:'In',value:formatRate(d.inRate)},{label:'Out',value:formatRate(d.outRate)},{label:'Arguments',value:JSON.stringify(d.arguments)}
  ]}/><Bindings bindings={d.bindings}/><LiveTap kind="exchange" vhost={d.vhost} name={d.name} exchangeType={d.type}/></Stack>
}
