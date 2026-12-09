import { atom, read, update, plugin, KeyValue, Text, Button } from 'orca'
import type { Capabilities } from '../broker/provider'
import type { SqsQueueInfo } from '../protocol-sqs'
import { QueueFeatureBadges } from './queues'
import type { QueueDetail, ExchangeDetail } from '../console-model'
import { formatBytes, formatRate, formatInt } from '../model'
import { AreaChart, Badge, KitBox, ListRow, SectionHeader, MenuButton, Stat } from './kit'
import { AddBinding, Unbind, DeleteExchange, openDeleteExchange } from './topology-actions'
import { exchangeNameProblem } from '../actions'
import { queueShapeDrift, readOnly } from './actions'
import type { QueueSample } from './overview-model'
import { StreamBrowser } from './stream'
import { LiveTap } from './tap'
import { QueueRates } from './rate-chart'
const extras = atom<Record<string,string>>({})
export function QueueBadges({detail:d, threshold, queueSettings, delayed}: {detail:QueueDetail; threshold?:number|null; queueSettings?: SqsQueueInfo; delayed?: number}) {
  const drift = queueShapeDrift(d.vhost, d.name)
  const tooltip = drift ? [...drift.added.map(p=>'Added: '+p), ...drift.removed.map(p=>'Removed: '+p), ...drift.changed.map(c=>'Changed: '+(c.path || '(root)')+' ('+c.from+' → '+c.to+')')].join('\n') : undefined
  return <KitBox className="f1-queue-badges" direction="row" align="center" gap="xs" wrap>
    {d.state && d.state.toLowerCase() !== 'unknown' && <Badge tone={d.state==='running'?'success':'neutral'}>{d.state}</Badge>}
    {threshold != null && <Badge tone="warning">over {formatInt(threshold)}</Badge>}
    {drift && <Badge tone="warning" tooltip={tooltip}>shape changed</Badge>}
    {queueSettings ? <><QueueFeatureBadges row={{ sqs: queueSettings, delayed }}/>{!queueSettings.fifo && <Badge>Standard</Badge>}</> : <><Badge>{d.type || 'queue'}</Badge><Badge>{d.durable ? 'durable' : 'transient'}</Badge></>}
  </KitBox>
}
export function QueueDetails({detail:d, samples = [], threshold, badgesInCrumb = false, findUsages = false, children, messageSection, onTopologyChanged = () => {}, sqs, queueSettings, delayed, capabilities, onOpenQueue}: {detail:QueueDetail; sqs?:boolean; queueSettings?: SqsQueueInfo; delayed?:number; capabilities?: Capabilities; onOpenQueue?: (name: string) => void; samples?: QueueSample[]; threshold?: number | null; badgesInCrumb?: boolean; findUsages?: boolean; children?: (items:{label:string;onPress:()=>unknown}[])=>import('orca').OrcaNode; onTopologyChanged?: () => void; messageSection?: import('orca').OrcaNode}) {
  const key = JSON.stringify([d.vhost,d.name])
  const extra = read(extras)[key] ?? (d.type==='stream'?'stream':'')
  const choose = (value:string) => update(extras, all=>({...all,[key]:extra===value?'':value}))
  const recent = samples.filter(s=>s.t >= (samples.at(-1)?.t ?? 0)-3600000)
  const delta = recent.length>1 ? d.messages-recent[0].messages : 0
  const duration = recent.length>1 ? Math.max(1,Math.round((recent.at(-1)!.t-recent[0].t)/60000)) : 0
  const span = Math.max(0,(samples.at(-1)?.t ?? 0)-(samples[0]?.t ?? 0))
  const sampleSpan = span < 60000 ? Math.round(span/1000)+' s' : Math.round(span/60000)+' min'
  const human = (label:string,value:unknown) => typeof value==='number' && /ttl|expires|timeout/.test(label) ? value>=3600000 ? Math.round(value/3600000*10)/10+' h' : value>=60000 ? Math.round(value/60000*10)/10+' min' : value>=1000 ? value/1000+' s' : value+' ms' : ''
  const showRates = !sqs || capabilities?.cloudwatchRates === true
  const showConsumers = capabilities?.consumers ?? !sqs
  const showTap = capabilities?.tap ?? !sqs
  const showStream = (capabilities?.stream ?? !sqs) && d.type === 'stream'
  const infoItems = [
    ...(showConsumers ? [{label:'Consumers',onPress:()=>choose('consumers')}] : []),
    ...(!sqs ? [{label:'Queue properties',onPress:()=>choose('properties')}] : []),
    ...(showTap ? [{label:'Live tap',onPress:()=>choose('tap')}] : []),
    ...(showStream ? [{label:'Stream browser',onPress:()=>choose('stream')}] : []),
    ...(findUsages ? [{label:'Find in code',onPress:()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}] : [])
  ]
  return <KitBox className="d-queue-detail f1-queue-detail" gap="none">
    {!badgesInCrumb && <QueueBadges detail={d} threshold={threshold} queueSettings={queueSettings} delayed={delayed}/>}
    <KitBox className="d-detail-summary f1-panel" gap="none">
      <SectionHeader title="Depth" aside={samples.length>1 ? "last "+sampleSpan : undefined}/>
      <KitBox className="d-detail-depth" direction="row" align="center" gap="sm"><Text weight="semibold">{formatInt(d.messages)}</Text>{delta!==0 && <Text tone={delta>0?'warning':'success'} size="xs">{delta>0?'↑':'↓'} {formatInt(Math.abs(delta))} in {duration>=60?'1 h':duration+' min'}</Text>}</KitBox>
      <AreaChart endpoint height={70} showLegend={false} yAxis="top" axis={samples.length>1?[sampleSpan+" ago","now"]:["now"]} series={[{label:'Queue depth',values:samples.length ? samples.map(s=>s.messages) : [d.messages],tone:threshold != null ? 'warning' : 'neutral'}]}/>
      <KitBox className="f1-breakdown" direction="row" gap="none">{[
        {value:formatInt(d.ready),label:'ready'},{value:formatInt(d.unacked),label:'unacked'},
        {value:showConsumers ? d.consumers : '—',label:'consumers'},{value:showRates ? formatRate(d.publishRate) : '—',label:'in'},{value:showRates ? formatRate(d.deliverRate) : '—',label:'out'}
      ].map(stat=><Stat {...stat}/>)}</KitBox>
    </KitBox>
    {showRates && <QueueRates samples={samples} publishRate={d.publishRate} deliverRate={d.deliverRate}/>}
    {children ? children(infoItems) : infoItems.length > 0 && <MenuButton icon="more" id={'detail-info'+key} accessibleLabel="Queue information" items={infoItems}/>}
    {queueSettings && <KitBox className="f1-panel" gap="none">
      <SectionHeader title="Queue settings"/>
      <KitBox className="d-argument-list" gap="xs">
        {[
          ['Visibility timeout', queueSettings.visibilityTimeoutSeconds],
          ['Retention', queueSettings.retentionSeconds],
          ['Delay', queueSettings.delaySeconds]
        ].map(([label,seconds])=><KitBox direction="row" justify="between" gap="sm"><Text muted>{label}</Text><Text>{seconds} s</Text></KitBox>)}
        {queueSettings.deadLetterQueue && <KitBox direction="row" justify="between" align="center" gap="sm" wrap>
          <Text muted>Dead-letter queue</Text>
          <Button variant="ghost" onPress={() => onOpenQueue?.(queueSettings.deadLetterQueue!)}>{queueSettings.deadLetterQueue}</Button>
          <Text muted>Max receives {queueSettings.maxReceiveCount ?? '—'}</Text>
        </KitBox>}
        {queueSettings.sourceQueues?.length ? <KitBox direction="row" justify="between" align="center" gap="sm" wrap>
          <Text muted>Source queues</Text>
          {queueSettings.sourceQueues.map(name => <Button variant="ghost" onPress={() => onOpenQueue?.(name)}>{name}</Button>)}
        </KitBox> : null}
      </KitBox>
    </KitBox>}
    {showStream && extra==='stream' && <StreamBrowser vhost={d.vhost} queue={d.name}/>}
    {showConsumers && extra==='consumers' && <KitBox gap="none"><SectionHeader title="Consumers" aside={String(d.consumers)}/>{d.consumerList.map(c=><ListRow title={c.tag} meta={c.channel} trailing={<Text size="xs" muted>{c.ackRequired ? 'Ack required' : 'No ack'} · Prefetch {c.prefetch}</Text>}/>)}{!d.consumerList.length && <Text muted>No consumers.</Text>}</KitBox>}
    {!sqs && extra==='properties' && <KeyValue items={[
      {label:'Ack',value:formatRate(d.ackRate)},{label:'Redeliver',value:formatRate(d.redeliverRate)},
      {label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Exclusive',value:d.exclusive},{label:'Node',value:d.node},
      {label:'Memory',value:formatBytes(d.memory)},{label:'Idle since',value:d.idleSince || '—'},{label:'Policy',value:d.policy || '—'}
    ]}/>}
    {showTap && extra==='tap' && <LiveTap kind="queue" vhost={d.vhost} name={d.name}/>}
    {messageSection}
    {!sqs && <KitBox className="f1-panel" gap="none"><SectionHeader title="Arguments" aside={<KitBox className="f1-count"><Text size="xs">{d.arguments ? Object.keys(d.arguments).length : 0}</Text></KitBox>}/>
      <KitBox className="d-argument-list" gap="xs">{Object.entries(d.arguments).map(([label,value])=><KitBox direction="row" justify="between" align="center" gap="sm"><Text muted>{label}</Text><KitBox direction="row" gap="xs"><KitBox className="d-mono"><Text>{typeof value==='string'?value:JSON.stringify(value)}</Text></KitBox>{human(label,value)&&<Text muted size="xs">{human(label,value)}</Text>}</KitBox></KitBox>)}</KitBox></KitBox>}
    {capabilities?.topology !== false && <KitBox className="d-binding-list f1-panel" gap="none"><SectionHeader title="Bindings" aside={String(d.bindings.length)}/>{d.bindings.map(b=>{
      const type = b.source===''?'direct':d.sourceTypes?.[b.source]
      return <ListRow title={b.source||'(default)'} badges={type?<KitBox className={'d-topo-type-'+type}><Badge>{type}</Badge></KitBox>:undefined} trailing={<KitBox direction="row" align="center"><KitBox className="d-mono"><Text>{b.routingKey}</Text></KitBox><Unbind vhost={d.vhost} binding={b} onDone={onTopologyChanged}/></KitBox>} meta={Object.keys(b.arguments).length?JSON.stringify(b.arguments):undefined}/>
    })}{!d.bindings.length&&<Text muted>No bindings.</Text>}<AddBinding vhost={d.vhost} name={d.name} kind="queue" onDone={onTopologyChanged}/></KitBox>}
  </KitBox>
}
export function ExchangeBadges({detail:d, findUsages=false}: {detail:ExchangeDetail; findUsages?:boolean}) {
  const canDelete = !read(readOnly) && !exchangeNameProblem(d.name)
  return <KitBox className="f1-queue-badges f1-detail-badges" direction="row" align="center" gap="xs" wrap>
    <Badge>{d.type}</Badge><Badge>{d.durable ? 'durable' : 'transient'}</Badge>
    {(findUsages || canDelete) && <MenuButton icon="more" id={'exchange-actions:'+JSON.stringify([d.vhost,d.name])} accessibleLabel="Exchange actions" items={[
      ...(findUsages ? [{label:'Find in code',onPress:()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}] : []),
      ...(canDelete ? [{label:'Delete exchange',tone:'danger' as const,onPress:()=>openDeleteExchange(d.vhost,d.name)}] : [])
    ]}/>}
  </KitBox>
}
export function ExchangeDetails({detail:d, onTopologyChanged = () => {}, onDeleted = () => {}}: {detail:ExchangeDetail; onTopologyChanged?:()=>void; onDeleted?:()=>void}) {
  return <KitBox className="f1-exchange-detail" gap="none">
    <DeleteExchange vhost={d.vhost} name={d.name} onDone={onDeleted}/>
    <KitBox className="f1-panel f1-exchange-properties" gap="sm">
      <KitBox className="f1-exchange-rates" gap="xs">
        <KitBox className="f1-rates-header" direction="row"><Text weight="semibold">Rates</Text></KitBox>
        <KitBox className="f1-rate-legend f1-queue-rate-legend" direction="row" align="center" wrap gap="lg">
          <KitBox className="d-chart-legend d-chart-tone-accent" direction="row" align="center" gap="xs"><Text muted size="xs">In</Text><Text weight="semibold">{formatRate(d.inRate)}</Text></KitBox>
          <KitBox className="d-chart-legend d-chart-tone-neutral" direction="row" align="center" gap="xs"><Text muted size="xs">Out</Text><Text weight="semibold">{formatRate(d.outRate)}</Text></KitBox>
        </KitBox>
      </KitBox>
      <SectionHeader title="Properties"/>
      <KitBox className="d-argument-list" gap="xs">{[
        {label:'Vhost',value:d.vhost},{label:'Auto delete',value:String(d.autoDelete)},{label:'Internal',value:String(d.internal)},
        {label:'Arguments',value:Object.keys(d.arguments).length ? JSON.stringify(d.arguments) : '—'}
      ].map(({label,value})=><KitBox gap="none"><Text muted>{label}</Text><KitBox className="d-mono"><Text>{value}</Text></KitBox></KitBox>)}</KitBox>
    </KitBox>
    <KitBox className="d-binding-list f1-panel" gap="none"><SectionHeader title="Bindings" aside={<KitBox className="f1-count"><Text muted size="xs">{d.bindings.length}</Text></KitBox>}/>
      {d.bindings.map(b=><ListRow title={b.destination} badges={<Badge>{b.destinationType}</Badge>} meta={Object.keys(b.arguments).length?JSON.stringify(b.arguments):undefined} trailing={<KitBox direction="row" align="center"><KitBox className="d-mono"><Text>{b.routingKey}</Text></KitBox><Unbind vhost={d.vhost} binding={b} onDone={onTopologyChanged}/></KitBox>}/>)}
      {!d.bindings.length && <Text muted>No bindings.</Text>}
      <AddBinding vhost={d.vhost} name={d.name} kind="exchange" onDone={onTopologyChanged}/>
    </KitBox>
    <LiveTap kind="exchange" vhost={d.vhost} name={d.name} exchangeType={d.type}/>
  </KitBox>
}
