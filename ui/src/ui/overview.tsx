import { Stack, Row, Text, Progress, Skeleton } from 'orca'
import { atom, read, set } from 'orca'
import { formatRate, formatBytes, formatInt, plural, type Snapshot, type TrendRangeId, TREND_RANGES } from '../model'
import { WatchedQueues } from './watchlist'
import { ActionRow, AreaChart, Badge, HeroCard, KitBox, ListRow, MenuButton, SectionHeader, Spark } from './kit'
import { attentionItems, heroSummary, queueThreshold, drainText, type QueueSample } from './overview-model'

export const trendRange = atom<TrendRangeId>('trendRange', '1h', { persist: 'plugin' })
const ranges = [{value:'5m',label:'Last 5 minutes'}, {value:'1h',label:'Last hour'}, {value:'24h',label:'Last 24 hours'}]

function nodeUptime(ms: number) {
  const hours = Math.floor(ms / 3600000)
  return hours >= 24 ? `up ${Math.floor(hours / 24)}d ${hours % 24}h` : hours ? `up ${hours}h` : `up ${Math.floor(ms / 60000)}m`
}

function ThinBar({ label, value, alarm }: { label: string; value: number; alarm?: boolean }) {
  return <KitBox className={'d-thin-bar' + (alarm ? ' alarm' : '')}><Progress label={label} labelHidden value={Math.max(0, Math.min(100, value))}/></KitBox>
}

export function Overview({ snapshot: s, queueHistory = {}, onOpen }: { snapshot: Snapshot; queueHistory?: Record<string, QueueSample[]>; onOpen: (vhost: string, name: string) => void }) {
  if (s.status === 'idle') return <Skeleton shape="block" label="Loading metrics"/>
  const t = s.totals
  const summary = heroSummary(s)
  const hour = s.trends?.['1h']
  const values = hour?.series.messages.values ?? s.history.filter(p => p.at >= s.fetchedAt - 3_600_000).map(p => p.messages)
  const top = [...s.queues].sort((a,b) => b.messages-a.messages).slice(0,6)
  const alerts = attentionItems(s)
  const rangeId = read(trendRange)
  const range = s.trends?.[rangeId]
  const from = range?.from ?? s.fetchedAt - TREND_RANGES[rangeId]
  const to = range?.to ?? s.fetchedAt
  const axis = [0, 1/3, 2/3].map(f => new Date(from+(to-from)*f).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',hour12:false})).concat('now')
  return <KitBox className="d-overview-grid">
    <KitBox className="d-overview-col left">
    <KitBox className="d-overview-hero">
      <HeroCard {...summary} stats={[
        { value: formatRate(t.publishRate), label:'in' }, { value:formatRate(t.deliverRate),label:'out' },
        {value:formatInt(t.unacked),label:'unacked'}, {value:formatInt(t.consumers),label:'consumers'}
      ]} values={values}/>
    </KitBox>
    <KitBox className="d-overview-throughput">
      <SectionHeader title="Throughput" aside={<KitBox className="d-range-pill"><MenuButton id="throughput-range" label="msg/s" accessibleLabel="Trend range" items={ranges.map(r => ({label:r.label,checked:r.value===rangeId,onPress:()=>set(trendRange,r.value as TrendRangeId)}))}/></KitBox>}/>
      <AreaChart height={64} axis={axis} series={[
        {label:'In '+formatRate(t.publishRate).replace('/s',''),values:range?.series.publishRate.values ?? [t.publishRate],tone:'accent'},
        {label:'Out '+formatRate(t.deliverRate).replace('/s',''),values:range?.series.deliverRate.values ?? [t.deliverRate],tone:'neutral'}
      ]}/>
    </KitBox>
    <KitBox className="d-overview-nodes" gap="md">
      {s.nodes.map(n => <Stack gap="xs">
        <SectionHeader title={n.name} aside={n.running && n.uptimeMs != null ? nodeUptime(n.uptimeMs) : undefined}/>
        <KitBox columns={2} gap="lg">
          <Stack gap="xs"><Text muted size="xs">Memory</Text><Text weight="semibold" tone={n.memAlarm?'danger':undefined}>{formatBytes(n.memUsed)} <Text muted size="xs">of {formatBytes(n.memLimit)}</Text></Text><ThinBar label="Memory" value={n.memLimit?n.memUsed/n.memLimit*100:0} alarm={n.memAlarm}/></Stack>
          <Stack gap="xs"><Text muted size="xs">Disk free</Text><Text weight="semibold" tone={n.diskAlarm?'danger':undefined}>{formatBytes(n.diskFree)} <Text muted size="xs">limit {formatBytes(n.diskFreeLimit)}</Text></Text><ThinBar label="Disk headroom above alarm threshold" value={n.diskFreeLimit > 0 ? n.diskFree > 0 ? 100*Math.max(0,1-n.diskFreeLimit/n.diskFree) : 0 : 0} alarm={n.diskAlarm}/></Stack>
        </KitBox>
        {(!n.running || n.memAlarm || n.diskAlarm) && <Text tone="danger">{[!n.running && 'Not running', n.memAlarm && 'Memory alarm', n.diskAlarm && 'Disk alarm'].filter(Boolean).join(' · ')}</Text>}
      </Stack>)}
    </KitBox>
    </KitBox>
    <KitBox className="d-overview-col right">
    {alerts.length > 0 && <KitBox className="d-overview-attention">
      <SectionHeader title="Needs attention" aside={String(alerts.length)}/>
      {alerts.map(a => <ActionRow tone={a.tone} title={a.title} detail={a.detail} action={{label:a.action.label,primary:a.action.kind==='redrive',onPress:()=>onOpen(a.action.vhost,a.action.queue)}}/>)}
    </KitBox>}
    <WatchedQueues snapshot={s} onOpen={onOpen}/>
    <KitBox className="d-overview-queues">
      <SectionHeader title="Queues" aside="by depth"/>
      {top.length ? top.map(q => {
        const threshold = queueThreshold(s,q)
        const tone = q.isDlq ? 'danger' : threshold != null ? 'warning' : 'neutral'
        return <ListRow title={q.name} meta={[`${formatRate(q.publishRate)} in`,plural(q.consumers,'consumer'),q.vhost === '/' ? '' : q.vhost,drainText(queueHistory[q.key] ?? [], s.fetchedAt)].filter(Boolean).join(' · ')}
          badges={q.isDlq ? <Badge tone="danger">DLQ</Badge> : threshold != null ? <Badge tone="warning">over {formatInt(threshold)}</Badge> : undefined}
          trailing={<Row gap="sm"><Spark values={queueHistory[q.key]?.map(p => p.messages) ?? [q.messages]} tone={tone}/><KitBox className="d-queue-number"><Text weight="semibold" tone={tone}>{formatInt(q.messages)}</Text></KitBox></Row>}
          onPress={()=>onOpen(q.vhost,q.name)}/>
      }) : <Text muted>No queues.</Text>}
    </KitBox>
    </KitBox>
  </KitBox>
}
