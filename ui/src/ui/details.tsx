import { atom, read, set, plugin, KeyValue, Text, Button, Heading, Tabs, Tab, type OrcaNode } from 'orca'
import type { Capabilities } from '../broker/provider'
import type { SqsQueueInfo } from '../protocol-sqs'
import { QueueFeatureBadges } from './queues'
import type { QueueDetail, ExchangeDetail } from '../console-model'
import { formatBytes, formatRate, formatInt } from '../model'
import { AreaChart, Badge, KitBox, ListRow, SectionHeader, MenuButton, Stat } from './kit'
import { AddBinding, Unbind, DeleteExchange, openDeleteExchange } from './topology-actions'
import { exchangeNameProblem } from '../actions'
import { PublishForm, queueShapeDrift, readOnly } from './actions'
import type { QueueSample } from './overview-model'
import { StreamBrowser } from './stream'
import { LiveTap } from './tap'
import { QueueRates } from './rate-chart'

type Selection = { vhost: string; name: string }
// The selected target is stable through data refreshes, and replaced on every navigation.
const section = atom<{ target: Selection; value: string } | null>(null)
function detailSection(target: Selection, fallback: string) {
  const selected = read(section)
  return {
    value: selected?.target === target ? selected.value : fallback,
    onChange: (value: string) => set(section, { target, value })
  }
}

export function DetailHeader({ back, name, onBack, children }: { back: 'Queues' | 'Exchanges'; name: string; onBack: () => void; children?: OrcaNode }) {
  return <KitBox className="d-detail-crumb" gap="xs">
    <Button variant="ghost" icon="next" onPress={onBack}>{back}</Button>
    <KitBox className="h-detail-title" direction="row" align="center" gap="xs" wrap>
      <Heading>{name}</Heading>
      {children}
    </KitBox>
  </KitBox>
}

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
type QueueDetailsProps = {
  selection: Selection
  detail: QueueDetail
  sqs?: boolean
  queueSettings?: SqsQueueInfo
  delayed?: number
  capabilities?: Capabilities
  onOpenQueue?: (name: string) => void
  samples?: QueueSample[]
  threshold?: number | null
  badgesInCrumb?: boolean
  findUsages?: boolean
  children?: (items: { label: string; onPress: () => unknown }[], showMessages: () => void) => OrcaNode
  onTopologyChanged?: () => void
  messageSection?: OrcaNode
}

export function QueueSummary({ detail: d, samples, threshold, showConsumers, showRates }: {
  detail: QueueDetail; samples: QueueSample[]; threshold?: number | null; showConsumers: boolean; showRates: boolean
}) {
  const end = samples.at(-1)?.t ?? 0
  const recent = samples.filter(s => s.t >= end - 5 * 60_000)
  const span = recent.length > 1 ? end - recent[0].t : 0
  const duration = span < 60_000 ? Math.max(1, Math.round(span / 1000)) + ' s' : Math.round(span / 60_000) + ' min'
  const delta = span ? d.messages - recent[0].messages : 0
  const values = recent.length ? recent.map(s => s.messages) : [d.messages]
  return <KitBox className="d-detail-summary" gap="none" tooltip={span ? 'Depth · last ' + duration : 'Depth'}>
    <KitBox className="d-detail-depth" direction="row" gap="sm" wrap>
      <Text weight="semibold" tone={threshold != null ? 'warning' : undefined}>{formatInt(d.messages)}</Text>
      <Text muted>messages</Text>
      {span > 0 && delta !== 0 && <KitBox className="h-depth-change">
        <Text size="xs" tone={delta > 0 ? 'warning' : delta < 0 ? 'success' : undefined}>
          {delta > 0 ? '↑ ' : delta < 0 ? '↓ ' : ''}{formatInt(Math.abs(delta))} in {duration}
        </Text>
      </KitBox>}
    </KitBox>
    <AreaChart height={52} showLegend={false} series={[{ label: 'Queue depth', values, tone: 'accent' }]}/>
    <KitBox className="h-detail-stats" direction="row" gap="none">
      <Stat value={formatInt(d.ready)} label="Ready"/>
      <Stat value={formatInt(d.unacked)} label="Unacked"/>
      <Stat value={showConsumers ? d.consumers : '—'} label="Consumers"/>
      <Stat value={showRates ? formatRate(d.publishRate) : '—'} label="In"/>
      <Stat value={showRates ? formatRate(d.deliverRate) : '—'} label="Out"/>
    </KitBox>
  </KitBox>
}

function Bindings({ detail, kind, onDone }: {
  detail: QueueDetail | ExchangeDetail; kind: 'queue' | 'exchange'; onDone: () => void
}) {
  return <KitBox className="d-binding-list f1-panel" gap="none">
    <SectionHeader title="Bindings" aside={<KitBox className="f1-count"><Text muted size="xs">{detail.bindings.length}</Text></KitBox>}/>
    {detail.bindings.map(binding => {
      const title = kind === 'exchange' ? binding.destination : binding.source || '(default)'
      const type = kind === 'exchange' ? binding.destinationType :
        binding.source === '' ? 'direct' : 'sourceTypes' in detail ? detail.sourceTypes?.[binding.source] : undefined
      return <ListRow title={title} badges={type && <Badge>{type}</Badge>}
        meta={Object.keys(binding.arguments).length ? JSON.stringify(binding.arguments) : undefined}
        trailing={<KitBox direction="row" align="center" gap="xs">
          <KitBox className="d-mono"><Text>{binding.routingKey}</Text></KitBox>
          <Unbind vhost={detail.vhost} binding={binding} onDone={onDone}/>
        </KitBox>}/>
    })}
    {!detail.bindings.length && <Text muted>No bindings.</Text>}
    <AddBinding vhost={detail.vhost} name={detail.name} kind={kind} onDone={onDone}/>
  </KitBox>
}

function argumentDuration(label: string, value: unknown) {
  if (typeof value !== 'number' || !/ttl|expires|timeout/.test(label)) return ''
  if (value >= 3_600_000) return Math.round(value / 360_000) / 10 + ' h'
  if (value >= 60_000) return Math.round(value / 6_000) / 10 + ' min'
  return value >= 1000 ? value / 1000 + ' s' : value + ' ms'
}

export function QueueDetails({
  selection, detail: d, samples = [], threshold, badgesInCrumb = false, findUsages = false, children,
  messageSection, onTopologyChanged = () => {}, sqs, queueSettings, delayed, capabilities, onOpenQueue
}: QueueDetailsProps) {
  const key = JSON.stringify([d.vhost,d.name])
  const args = Object.entries(d.arguments)
  const showRates = !sqs || capabilities?.cloudwatchRates === true
  const showConsumers = capabilities?.consumers ?? !sqs
  const showTap = capabilities?.tap ?? !sqs
  const showStream = (capabilities?.stream ?? !sqs) && d.type === 'stream'
  const messages = showStream ? <StreamBrowser vhost={d.vhost} queue={d.name}/> : messageSection
  const tabs = detailSection(selection, messages ? 'messages' : queueSettings ? 'settings' : 'bindings')
  const choose = tabs.onChange
  const infoItems = [
    ...(showConsumers ? [{label:'Consumers',onPress:()=>choose('consumers')}] : []),
    ...(!sqs ? [{label:'Queue properties',onPress:()=>choose('properties')}] : []),
    ...(showTap ? [{label:'Live tap',onPress:()=>choose('tap')}] : []),
    ...(showStream ? [{label:'Stream browser',onPress:()=>choose('messages')}] : []),
    ...(findUsages ? [{label:'Find in code',onPress:()=>plugin.request('ide.findUsages',{name:d.name}).catch(()=>{})}] : [])
  ]
  return <KitBox className="d-queue-detail" gap="md">
    {!badgesInCrumb && <QueueBadges detail={d} threshold={threshold} queueSettings={queueSettings} delayed={delayed}/>}
    <QueueSummary detail={d} samples={samples} threshold={threshold} showConsumers={showConsumers} showRates={showRates}/>
    {children ? children(infoItems, () => choose('messages')) : infoItems.length > 0 && <KitBox className="h-queue-info" direction="row">
      <MenuButton icon="more" id={'detail-info'+key} accessibleLabel="Queue information" items={infoItems}/>
    </KitBox>}
    <Tabs label="Queue sections" {...tabs}>
      {messages && <Tab value="messages" label="Messages">{messages}</Tab>}
      {capabilities?.topology !== false && <Tab value="bindings" label={`Bindings ${d.bindings.length}`}>
        <Bindings kind="queue" detail={d} onDone={onTopologyChanged}/>
      </Tab>}
      {!sqs && <Tab value="arguments" label={`Arguments ${args.length}`}>
        <KitBox className="f1-panel" gap="none">
          <SectionHeader title="Arguments" aside={<KitBox className="f1-count"><Text size="xs">{args.length}</Text></KitBox>}/>
          <KitBox className="d-argument-list" gap="xs">
            {args.map(([label, value]) => {
              const duration = argumentDuration(label, value)
              return <KitBox direction="row" justify="between" align="center" gap="sm">
                <Text muted>{label}</Text>
                <KitBox direction="row" gap="xs">
                  <KitBox className="d-mono"><Text>{typeof value === 'string' ? value : JSON.stringify(value)}</Text></KitBox>
                  {duration && <Text muted size="xs">{duration}</Text>}
                </KitBox>
              </KitBox>
            })}
          </KitBox>
        </KitBox>
      </Tab>}
      {showRates && <Tab value="rates" label="Rates">
        <QueueRates samples={samples} publishRate={d.publishRate} deliverRate={d.deliverRate}/>
      </Tab>}
      {showConsumers && <Tab value="consumers" label="Consumers">
        <KitBox className="f1-panel" gap="none">
          <SectionHeader title="Consumers" aside={String(d.consumers)}/>
          {d.consumerList.map(c => <ListRow title={c.tag} meta={c.channel}
            trailing={<Text size="xs" muted>{c.ackRequired ? 'Ack required' : 'No ack'} · Prefetch {c.prefetch}</Text>}/>)}
          {!d.consumerList.length && <Text muted>No consumers.</Text>}
        </KitBox>
      </Tab>}
      {!sqs && <Tab value="properties" label="Queue properties">
        <KeyValue items={[
          {label:'Ack',value:formatRate(d.ackRate)},{label:'Redeliver',value:formatRate(d.redeliverRate)},
          {label:'Durable',value:d.durable},{label:'Auto delete',value:d.autoDelete},{label:'Exclusive',value:d.exclusive},{label:'Node',value:d.node},
          {label:'Memory',value:formatBytes(d.memory)},{label:'Idle since',value:d.idleSince || '—'},{label:'Policy',value:d.policy || '—'}
        ]}/>
      </Tab>}
      {showTap && <Tab value="tap" label="Live tap">
        <LiveTap kind="queue" vhost={d.vhost} name={d.name}/>
      </Tab>}
      {queueSettings && <Tab value="settings" label="Queue settings">
        <KitBox className="f1-panel" gap="none">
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
        </KitBox>
      </Tab>}
    </Tabs>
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
export function ExchangeDetails({selection, detail:d, onTopologyChanged, onPublished, onDeleted}: {
  selection: Selection; detail: ExchangeDetail; onTopologyChanged: () => void; onPublished: () => void; onDeleted: () => void
}) {
  const ro = read(readOnly)
  const publish = !ro && !d.internal
  const tabs = detailSection(selection, 'bindings')
  return <KitBox className="f1-exchange-detail" gap="md">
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
    <Tabs label="Exchange sections" value={publish ? tabs.value : 'bindings'} onChange={tabs.onChange}>
      <Tab value="bindings" label={`Bindings ${d.bindings.length}`}>
        <Bindings kind="exchange" detail={d} onDone={onTopologyChanged}/>
      </Tab>
      {publish && <Tab value="publish" label="Publish">
        <PublishForm vhost={d.vhost} exchange={d.name} onDone={onPublished}/>
      </Tab>}
    </Tabs>
    {!ro && d.internal && <Text muted size="xs">Internal exchanges do not accept published messages.</Text>}
    <LiveTap kind="exchange" vhost={d.vhost} name={d.name} exchangeType={d.type}/>
  </KitBox>
}
