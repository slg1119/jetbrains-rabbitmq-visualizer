import { atom, read, set, Input, Row, Text, Progress, type OrcaNode, type TableSort } from 'orca'
import { formatInt, formatRate, plural, type QueueRow, type Snapshot } from '../model'
import { Badge, ChipGroup, KitBox, ListRow, MenuButton } from './kit'
import { watchMenu } from './watchlist'
import { drainText, queueThreshold, type QueueSample } from './overview-model'

type Filter = 'all' | 'warning' | 'dlq' | 'idle'
const filter = atom('filter', '', { persist: 'plugin' })
const category = atom<Filter>('queueCategory', 'all', { persist: 'plugin' })
const hideEmpty = atom('hideEmpty', false, { persist: 'plugin' })
const sort = atom<TableSort>('sort', { column: 'messages', direction: 'desc' }, { persist: 'plugin' })
const sorts = [
  ['messages', 'depth'], ['name', 'name'], ['vhost', 'vhost'], ['ready', 'ready'],
  ['unacked', 'unacked'], ['consumers', 'consumers'], ['publishRate', 'in/s'], ['deliverRate', 'out/s']
] as const
const idle = (q: QueueRow) => !q.isDlq && !q.messages && !q.delayed && !q.consumers && !q.publishRate && !q.deliverRate

export function QueueFeatureBadges({ row }: { row: Pick<QueueRow, 'delayed' | 'sqs'> }) {
  return <>{row.sqs?.fifo && <Badge>FIFO</Badge>}{!!row.delayed && row.delayed > 0 && <Badge>delayed {formatInt(row.delayed)}</Badge>}</>
}

/** A queue's depth and the threshold share a scale, even when the list is filtered. */
export function QueueDepth({ row, max, threshold, metric, samples, overview }: {
  row: QueueRow; max: number; threshold: number | null; metric: Snapshot['metric']; samples: QueueSample[]; overview?: boolean
}) {
  const tone = row.isDlq && row.messages > 0 ? 'danger' : threshold !== null ? 'warning' : 'neutral'
  const delta = samples.length > 1 ? samples.at(-1)!.messages - samples[0].messages : undefined
  return <KitBox className={`h-queue-depth ${tone}`}>
    <KitBox direction="row" justify="end" align="center" gap="xs">
      {delta !== undefined && (overview ? delta !== 0 : row.messages > 0) && <KitBox className="h-depth-trend" tooltip={delta > 0 ? 'Depth increasing' : delta < 0 ? 'Depth decreasing' : 'Depth unchanged'}>
        <Text muted size="xs">{delta > 0 ? '▲' : delta < 0 ? '▼' : '–'}</Text>
      </KitBox>}
      <Text weight="semibold" tone={tone} muted={!row.messages}>{formatInt(row.messages)}</Text>
    </KitBox>
    <KitBox className="h-depth-meter">
      <Progress label="Queue depth" labelHidden value={max ? row.messages / max * 100 : 0}/>
      {metric === 'messages' && threshold !== null && max > 0 && threshold <= max &&
        <KitBox className="h-depth-tick"><Progress label="Threshold" labelHidden value={threshold / max * 100}/></KitBox>}
    </KitBox>
  </KitBox>
}

export function QueuesList({ snapshot: s, history, onOpen, footer }: {
  snapshot: Snapshot; history: Record<string, QueueSample[]>; onOpen: (vhost: string, name: string) => void; footer?: OrcaNode
}) {
  const rate = (value: number) => s.broker === 'sqs' && !s.capabilities?.cloudwatchRates ? '—' : formatRate(value)
  const order = read(sort)
  const term = read(filter).toLowerCase()
  const matching = s.queues.filter(q => (!read(hideEmpty) || q.messages > 0 || !!q.delayed) &&
    (q.name.toLowerCase().includes(term) || q.vhost.toLowerCase().includes(term)))
  const matches = (q: QueueRow, value: Filter) => value === 'all' ||
    (value === 'warning' && queueThreshold(s, q) !== null) ||
    (value === 'dlq' && q.isDlq) || (value === 'idle' && idle(q))
  const options = (['All', 'Warning', 'DLQ', 'Idle'] as const).map(label => {
    const value = label.toLowerCase() as Filter
    return { label, value, count: matching.filter(q => matches(q, value)).length }
  })
  const rows = matching.filter(q => matches(q, read(category))).sort((a,b) => {
    const x = a[order.column as keyof QueueRow], y = b[order.column as keyof QueueRow]
    return (typeof x === 'number' && typeof y === 'number' ? x-y : String(x).localeCompare(String(y))) * (order.direction === 'asc' ? 1 : -1)
  })
  const maxDepth = s.queues.reduce((max, q) => Math.max(max, q.messages), 0)
  return <KitBox className="d-queues">
    <Row align="center" gap="sm">
      <KitBox grow><Input label="Filter queues" labelHidden placeholder="Filter queues" type="search" value={read(filter)} onChange={v => set(filter,v)}/></KitBox>
      <KitBox className="d-menu-pill"><MenuButton id="queue-sort" label={'Sort: ' + (sorts.find(([key]) => key === order.column)?.[1] ?? 'depth')} accessibleLabel="Sort queues" items={[
        ...sorts.flatMap(([column,label]) => (['desc','asc'] as const).map(direction => ({
          label: label + (direction === 'desc' ? ' ↓' : ' ↑'), checked: order.column === column && order.direction === direction,
          onPress: () => set(sort, {column,direction})
        }))),
        {label:'Hide empty', checked:read(hideEmpty), onPress:()=>set(hideEmpty,!read(hideEmpty))}
      ]}/></KitBox>
    </Row>
    <ChipGroup options={options} value={read(category)} onChange={v=>set(category,v)}/>
    <KitBox className="d-queues-list" gap="none">
      <KitBox className="d-queues-head" direction="row" align="center" gap="sm">
        <KitBox grow><Text muted size="xs">Queue</Text></KitBox>
        <Text muted size="xs">Messages</Text>
      </KitBox>
      {rows.map(q => {
        const threshold = queueThreshold(s,q)
        const isIdle = idle(q)
        const samples = history[q.key] ?? []
        const meta = q.isDlq && !q.consumersUnknown ? 'dead letters' : [rate(q.publishRate)+' in', rate(q.deliverRate)+' out', q.consumersUnknown ? '— consumers' : plural(q.consumers,'consumer')].join(' · ')
        const empty = !q.messages && (q.isDlq || isIdle)
        const drain = drainText(samples,s.fetchedAt)
        const description = [meta, empty ? 'empty' : '', q.vhost === '/' ? '' : q.vhost, empty && drain === 'empty' ? '' : drain].filter(Boolean).join(' · ')
        return <ListRow title={q.name} meta={description} tooltip={q.name + '\n' + description}
          badges={<Row gap="xs" wrap>
            {threshold !== null && <Badge tone="warning">over {formatInt(threshold)}</Badge>}
            {q.isDlq && <Badge tone="danger">DLQ</Badge>}
            {isIdle && <Badge>idle</Badge>}
            <QueueFeatureBadges row={q}/>
          </Row>}
          trailing={<>
            <KitBox className="d-row-menu"><MenuButton id={'queue-watch:'+q.key} icon="more" accessibleLabel={'Actions for '+q.name} items={[watchMenu(q.vhost,q.name)]}/></KitBox>
            <QueueDepth row={q} max={maxDepth} threshold={threshold} metric={s.metric} samples={samples}/>
          </>}
          onPress={()=>onOpen(q.vhost,q.name)}/>
      })}
      {!rows.length && <Text muted>No matching queues.</Text>}
      <KitBox className="h-queue-footer" direction="row" align="center" justify="between" wrap><Text muted size="xs">{rows.length} of {s.queueCount} queues</Text>{footer}</KitBox>
    </KitBox>
  </KitBox>
}
