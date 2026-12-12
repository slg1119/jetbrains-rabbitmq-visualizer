import { atom, read, set, Button, Stack, Text, Progress, Skeleton } from 'orca'
import { formatRate, formatBytes, formatInt, plural, type Snapshot, type TrendRangeId, TREND_RANGES } from '../model'
import { QueueDepth, QueueFeatureBadges } from './queues'
import { WatchedQueues } from './watchlist'
import { ActionRow, AreaChart, Badge, HeroCard, KitBox, ListRow, MenuButton, SectionHeader } from './kit'
import { attentionItems, heroSummary, queueThreshold, drainText, type QueueSample } from './overview-model'

export const trendRange = atom<TrendRangeId>('trendRange', '1h', { persist: 'plugin' })
const expandedAttention = atom(false)
const attentionLimit = 3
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
  const showRates = s.broker !== 'sqs' || s.capabilities?.cloudwatchRates === true
  const rate = (value: number) => showRates ? formatRate(value) : '—'
  const t = s.totals
  const summary = heroSummary(s)
  const hour = s.trends?.['1h']
  const values = hour?.series.messages.values ?? s.history.filter(p => p.at >= s.fetchedAt - 3_600_000).map(p => p.messages)
  const top = [...s.queues].sort((a,b) => b.messages-a.messages).slice(0,6)
  const alerts = attentionItems(s)
  const expanded = read(expandedAttention)
  const rangeId = read(trendRange)
  const range = s.trends?.[rangeId]
  const from = range?.from ?? s.fetchedAt - TREND_RANGES[rangeId]
  const to = range?.to ?? s.fetchedAt
  const axis = [0, 1/3, 2/3].map(f => new Date(from+(to-from)*f).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',hour12:false})).concat('now')
  return <KitBox className="d-overview-grid">
    <KitBox className="d-overview-col left">
      <KitBox className="d-overview-hero">
        <HeroCard {...summary} statColumns={4} stats={[
          { value: rate(t.publishRate), label: 'In' },
          { value: rate(t.deliverRate), label: 'Out' },
          { value: formatInt(t.unacked), label: 'Unacked' },
          { value: s.broker === 'sqs' && s.capabilities?.consumers !== true ? '—' : formatInt(t.consumers), label: 'Consumers' }
        ]} values={values}/>
      </KitBox>
      <KitBox className="d-overview-throughput">
        <KitBox className="f1-throughput-header" direction="row" align="center" gap="xs" wrap>
          <Text weight="semibold">Throughput</Text>
          <Text muted size="xs">{rangeId==='1h'?'last hour':rangeId==='5m'?'last 5 min':'last 24 h'}</Text>
          <KitBox grow/>
          <KitBox className="f1-rate-legend" direction="row" align="center" gap="sm">
            <KitBox className="d-chart-legend d-chart-tone-accent" direction="row" align="center" gap="xs"><Text muted size="xs">In</Text><Text weight="semibold">{rate(t.publishRate).replace('/s','')}</Text></KitBox>
            <KitBox className="d-chart-legend d-chart-tone-neutral" direction="row" align="center" gap="xs"><Text muted size="xs">Out</Text><Text weight="semibold">{rate(t.deliverRate).replace('/s','')}</Text></KitBox>
          </KitBox>
          {showRates && <KitBox className="d-range-pill"><MenuButton id="throughput-range" label="msg/s" accessibleLabel="Trend range" items={ranges.map(r => ({label:r.label,checked:r.value===rangeId,onPress:()=>set(trendRange,r.value as TrendRangeId)}))}/></KitBox>}
        </KitBox>
        {showRates && <AreaChart endpoint height={64} axis={axis} showLegend={false} yAxis series={[
          {label:'In '+rate(t.publishRate).replace('/s',''),values:range?.series.publishRate.values.length ? range.series.publishRate.values : [t.publishRate],tone:'accent'},
          {label:'Out '+rate(t.deliverRate).replace('/s',''),values:range?.series.deliverRate.values.length ? range.series.deliverRate.values : [t.deliverRate],tone:'neutral'}
        ]}/>}
      </KitBox>
    </KitBox>
    <KitBox className="d-overview-col right">
      {alerts.length > 0 && <KitBox className="d-overview-attention">
        <SectionHeader title="Needs attention" aside={String(alerts.length)}/>
        {(expanded ? alerts : alerts.slice(0, attentionLimit)).map(({ tone, title, detail, action }) =>
          <ActionRow tone={action.kind === 'peek' ? 'danger' : tone} title={title} detail={detail}
            queueName={action.kind === 'redrive' ? undefined : action.queue}
            action={{ label: action.label, primary: action.kind === 'redrive', onPress: () => onOpen(action.vhost, action.queue) }}/>)}
        {alerts.length > attentionLimit && <Button variant="ghost" size="sm" onPress={() => set(expandedAttention, !expanded)}>
          {expanded ? 'Show less' : `Show ${alerts.length - attentionLimit} more`}
        </Button>}
      </KitBox>}
      <WatchedQueues snapshot={s} onOpen={onOpen}/>
      <KitBox className="d-overview-queues">
        <SectionHeader title="Queues by depth" aside="messages"/>
        {top.length ? top.map(q => {
          const threshold = queueThreshold(s, q)
          const samples = queueHistory[q.key] ?? []
          const meta = [`${rate(q.publishRate)} in`, q.consumersUnknown ? '— consumers' : plural(q.consumers, 'consumer'),
            q.vhost === '/' ? '' : q.vhost, drainText(samples, s.fetchedAt)].filter(Boolean).join(' · ')
          return <ListRow title={q.name} meta={meta} tooltip={q.name + '\n' + meta}
            badges={<>
              {q.isDlq ? <Badge tone="danger">DLQ</Badge> : threshold !== null ? <Badge tone="warning">over {formatInt(threshold)}</Badge> : undefined}
              <QueueFeatureBadges row={q}/>
            </>}
            trailing={<QueueDepth overview row={q} max={top[0].messages} threshold={threshold} metric={s.metric} samples={samples}/>}
            onPress={() => onOpen(q.vhost, q.name)}/>
        }) : <Text muted>No queues.</Text>}
      </KitBox>
      {s.nodes.length > 0 && <KitBox className="d-overview-nodes" gap="md">
        {s.nodes.map(n => <Stack gap="xs">
          <KitBox className="f1-node-header" direction="row" align="center" gap="xs">
            <Text weight="semibold">Node</Text><KitBox className="d-mono" grow tooltip={n.running && n.uptimeMs != null ? nodeUptime(n.uptimeMs) : undefined}><Text truncate>{n.name}</Text></KitBox>
            <KitBox direction="row" align="center" gap="xs" tooltip={n.diskFreeLimit>0 ? "Disk limit "+formatBytes(n.diskFreeLimit) : undefined}><Text muted size="xs">Disk</Text><Text weight="semibold" tone={n.diskAlarm?'danger':undefined}>{formatBytes(n.diskFree)}</Text><Text muted size="xs">free</Text></KitBox>
          </KitBox>
          <KitBox className="f1-node-memory" direction="row" align="center" gap="sm">
            <Text muted size="xs">Memory</Text>
            {n.memLimit>0 && <KitBox grow><ThinBar label="Memory" value={n.memUsed/n.memLimit*100} alarm={n.memAlarm}/></KitBox>}
            <KitBox direction="row" align="center" gap="xs"><Text weight="semibold" tone={n.memAlarm?'danger':undefined}>{formatBytes(n.memUsed)}</Text>{n.memLimit>0 && <Text muted size="xs">of {formatBytes(n.memLimit)} limit</Text>}</KitBox>
          </KitBox>
          {(!n.running || n.memAlarm || n.diskAlarm) && <Text tone="danger">{[!n.running && 'Not running', n.memAlarm && 'Memory alarm', n.diskAlarm && 'Disk alarm'].filter(Boolean).join(' · ')}</Text>}
        </Stack>)}
      </KitBox>}
    </KitBox>
  </KitBox>
}
