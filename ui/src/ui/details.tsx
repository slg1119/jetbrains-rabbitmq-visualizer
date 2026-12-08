import { atom, read, update, plugin, Heading, KeyValue, Text } from 'orca'
import type { QueueDetail, ExchangeDetail } from '../console-model'
import { formatBytes, formatRate, formatInt } from '../model'
import { AreaChart, Badge, KitBox, ListRow, SectionHeader, MenuButton } from './kit'
import { AddBinding, Unbind, DeleteExchange, openDeleteExchange } from './topology-actions'
import { exchangeNameProblem } from '../actions'
import { queueShapeDrift, readOnly } from './actions'
import type { QueueSample } from './overview-model'
import { StreamBrowser } from './stream'
import { LiveTap } from './tap'
import { QueueRates } from './rate-chart'
const exchangeName = (name: string) => name || '(AMQP default)'
const extras = atom<Record<string,string>>({})
export function QueueDetails({detail:d, samples = [], threshold, findUsages = false, children, messageSection, onTopologyChanged = () => {}}: {detail:QueueDetail; samples?: QueueSample[]; threshold?: number | null; findUsages?: boolean; children?: (items:{label:string;onPress:()=>unknown}[])=>import('orca').OrcaNode; onTopologyChanged?: () => void; messageSection?: import('orca').OrcaNode}) {
  const drift = queueShapeDrift(d.vhost, d.name)
  const tooltip = drift ? [...drift.added.map(p=>'Added: '+p), ...drift.removed.map(p=>'Removed: '+p), ...drift.changed.map(c=>'Changed: '+(c.path || '(root)')+' ('+c.from+' → '+c.to+')')].join('\n') : undefined
  const key = JSON.stringify([d.vhost,d.name])
  const extra = read(extras)[key] ?? (d.type==='stream'?'stream':'')
  const choose = (value:string) => update(extras, all=>({...all,[key]:extra===value?'':value}))
  const recent = samples.filter(s=>s.t >= (samples.at(-1)?.t ?? 0)-3600000)
  const delta = recent.length>1 ? d.messages-recent[0].messages : 0
  const duration = recent.length>1 ? Math.max(1,Math.round((recent.at(-1)!.t-recent[0].t)/60000)) : 0
  const human = (label:string,value:unknown) => typeof value==='number' && /ttl|expires|timeout/.test(label) ? value>=3600000 ? Math.round(value/3600000*10)/10+' h' : value>=60000 ? Math.round(value/60000*10)/10+' min' : value>=1000 ? value/1000+' s' : value+' ms' : ''
  return <KitBox className="d-queue-detail" gap="none">
    <KitBox className="d-detail-summary" gap="none">
      <KitBox className="d-detail-title" direction="row" wrap align="center" gap="xs"><Heading level={2}>{d.name}</Heading>{threshold != null ? <Badge tone="warning">over {formatInt(threshold)}</Badge> : <Badge>{d.state || 'Unknown'}</Badge>}{drift && <Badge tone="warning" tooltip={tooltip}>shape changed</Badge>}<KitBox grow/><Text muted size="xs">{d.type || 'queue'} · {d.durable ? 'durable' : 'transient'}</Text></KitBox>
      <KitBox className="d-detail-depth" direction="row" align="center" gap="sm"><Text weight="semibold">{formatInt(d.messages)}</Text>{delta!==0 && <Text tone={delta>0?'warning':'success'} size="xs">{delta>0?'↑':'↓'} {formatInt(Math.abs(delta))} in {duration>=60?'1 h':duration+' min'}</Text>}</KitBox>
      <Text muted size="xs">{formatInt(d.ready)} ready · {formatInt(d.unacked)} unacked · {d.consumers} consumers · {formatRate(d.publishRate)} in · {formatRate(d.deliverRate)} out</Text>
      <AreaChart endpoint height={52} series={[{label:'Queue depth',values:samples.length ? samples.map(s=>s.messages) : [d.messages],tone:threshold != null ? 'warning' : 'neutral'}]}/>
    </KitBox>
    <QueueRates samples={samples} publishRate={d.publishRate} deliverRate={d.deliverRate}/>
    {children ? children([
      {label:'Consumers',onPress:()=>choose('consumers')},{label:'Queue properties',onPress:()=>choose('properties')},{label:'Live tap',onPress:()=>choose('tap')},
      ...(d.type==='stream'?[{label:'Stream browser',onPress:()=>choose('stream')}]:[]),
      ...(findUsages?[{label:'Find in code',onPress:()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}]:[])
    ]) : <MenuButton icon="more" id={'detail-info'+key} accessibleLabel="Queue information" items={[
      {label:'Consumers',onPress:()=>choose('consumers')},{label:'Queue properties',onPress:()=>choose('properties')},{label:'Live tap',onPress:()=>choose('tap')},
      ...(d.type==='stream'?[{label:'Stream browser',onPress:()=>choose('stream')}]:[]),
      ...(findUsages?[{label:'Find in code',onPress:()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}]:[])
    ]}/>}
    {extra==='stream' && <StreamBrowser vhost={d.vhost} queue={d.name}/>}
    {extra==='consumers' && <KitBox gap="none"><SectionHeader title="Consumers" aside={String(d.consumers)}/>{d.consumerList.map(c=><ListRow title={c.tag} meta={c.channel} trailing={<Text size="xs" muted>{c.ackRequired ? 'Ack required' : 'No ack'} · Prefetch {c.prefetch}</Text>}/>)}{!d.consumerList.length && <Text muted>No consumers.</Text>}</KitBox>}
    {extra==='properties' && <KeyValue items={[
      {label:'Ack',value:formatRate(d.ackRate)},{label:'Redeliver',value:formatRate(d.redeliverRate)},
      {label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Exclusive',value:d.exclusive},{label:'Node',value:d.node},
      {label:'Memory',value:formatBytes(d.memory)},{label:'Idle since',value:d.idleSince || '—'},{label:'Policy',value:d.policy || '—'}
    ]}/>}
    {extra==='tap' && <LiveTap kind="queue" vhost={d.vhost} name={d.name}/>}
    <KitBox gap="none"><SectionHeader title="Arguments"/>
      <KitBox className="d-argument-list" gap="xs">{Object.entries(d.arguments).map(([label,value])=><KitBox direction="row" justify="between" align="center" gap="sm"><Text muted>{label}</Text><KitBox direction="row" gap="xs"><KitBox className="d-mono"><Text>{typeof value==='string'?value:JSON.stringify(value)}</Text></KitBox>{human(label,value)&&<Text muted size="xs">{human(label,value)}</Text>}</KitBox></KitBox>)}</KitBox></KitBox>
    <KitBox className="d-binding-list" gap="none"><SectionHeader title="Bindings" aside={String(d.bindings.length)}/>{d.bindings.map(b=>{
      const type = b.source===''?'direct':d.sourceTypes?.[b.source]
      return <ListRow title={b.source||'(default)'} badges={type?<KitBox className={'d-topo-type-'+type}><Badge>{type}</Badge></KitBox>:undefined} trailing={<KitBox direction="row" align="center"><KitBox className="d-mono"><Text>{b.routingKey}</Text></KitBox><Unbind vhost={d.vhost} binding={b} onDone={onTopologyChanged}/></KitBox>} meta={Object.keys(b.arguments).length?JSON.stringify(b.arguments):undefined}/>
    })}{!d.bindings.length&&<Text muted>No bindings.</Text>}<AddBinding vhost={d.vhost} name={d.name} kind="queue" onDone={onTopologyChanged}/></KitBox>
    {messageSection}
  </KitBox>
}
export function ExchangeDetails({detail:d, findUsages = false, onTopologyChanged = () => {}, onDeleted = () => {}}: {detail:ExchangeDetail; findUsages?:boolean; onTopologyChanged?:()=>void; onDeleted?:()=>void}) {
  const canDelete = !read(readOnly) && !exchangeNameProblem(d.name)
  return <KitBox className="d-queue-detail" gap="none">
    <KitBox className="d-detail-summary" gap="none">
      <KitBox className="d-detail-title" direction="row" wrap align="center" gap="xs">
        <Heading level={2}>{exchangeName(d.name)}</Heading><Badge>{d.type}</Badge><KitBox grow/><Text muted size="xs">{d.durable ? 'durable' : 'transient'}</Text>
        {(findUsages || canDelete) && <MenuButton icon="more" id={'exchange-actions:'+JSON.stringify([d.vhost,d.name])} accessibleLabel="Exchange actions" items={[
          ...(findUsages ? [{label:'Find in code',onPress:()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}] : []),
          ...(canDelete ? [{label:'Delete exchange',tone:'danger' as const,onPress:()=>openDeleteExchange(d.vhost,d.name)}] : [])
        ]}/>}
      </KitBox>
      <Text muted size="xs">{formatRate(d.inRate)} in · {formatRate(d.outRate)} out</Text>
    </KitBox>
    <DeleteExchange vhost={d.vhost} name={d.name} onDone={onDeleted}/>
    <KitBox gap="none"><SectionHeader title="Properties"/>
      <KitBox className="d-argument-list" gap="xs">{[
        {label:'Vhost',value:d.vhost},{label:'Auto delete',value:String(d.autoDelete)},{label:'Internal',value:String(d.internal)},
        {label:'Arguments',value:Object.keys(d.arguments).length ? JSON.stringify(d.arguments) : '—'}
      ].map(({label,value})=><KitBox direction="row" justify="between" align="center" gap="sm"><Text muted>{label}</Text><KitBox className="d-mono"><Text>{value}</Text></KitBox></KitBox>)}</KitBox>
    </KitBox>
    <KitBox className="d-binding-list" gap="none"><SectionHeader title="Bindings" aside={String(d.bindings.length)}/>
      {d.bindings.map(b=><ListRow title={b.destination} badges={<Badge>{b.destinationType}</Badge>} meta={Object.keys(b.arguments).length?JSON.stringify(b.arguments):undefined} trailing={<KitBox direction="row" align="center"><KitBox className="d-mono"><Text>{b.routingKey}</Text></KitBox><Unbind vhost={d.vhost} binding={b} onDone={onTopologyChanged}/></KitBox>}/>)}
      {!d.bindings.length && <Text muted>No bindings.</Text>}
      <AddBinding vhost={d.vhost} name={d.name} kind="exchange" onDone={onTopologyChanged}/>
    </KitBox>
    <LiveTap kind="exchange" vhost={d.vhost} name={d.name} exchangeType={d.type}/>
  </KitBox>
}
