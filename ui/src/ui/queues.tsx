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
  return <KitBox className="d-queues" gap="sm">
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
    <KitBox className="d-queues-list f1-panel" gap="none">
      <KitBox className="d-queues-head" direction="row" align="center" gap="sm">
        <KitBox grow><Text muted size="xs">Queue</Text></KitBox>
        <KitBox className="d-queue-number"><Text muted size="xs">Messages</Text></KitBox>
      </KitBox>
      {rows.map(q => {
        const threshold = queueThreshold(s,q)
        const isIdle = idle(q)
        const tone = q.isDlq && q.messages > 0 ? 'danger' : 'neutral'
        const samples = history[q.key] ?? []
        const trend = samples.length > 1 ? Math.sign(samples.at(-1)!.messages - samples[0].messages) : 0
        const meta = q.isDlq && !q.consumersUnknown ? 'dead letters' : [rate(q.publishRate)+' in', rate(q.deliverRate)+' out', q.consumersUnknown ? '— consumers' : plural(q.consumers,'consumer')].join(' · ')
        const empty = !q.messages && (q.isDlq || isIdle)
        const drain = drainText(samples,s.fetchedAt)
        return <KitBox className={`f1-depth-row f1-list-queue-row ${tone}`}><ListRow title={q.name} meta={[meta, empty ? 'empty' : '', q.vhost === '/' ? '' : q.vhost, empty && drain === 'empty' ? '' : drain].filter(Boolean).join(' · ')}
          badges={<Row gap="xs" wrap>{threshold !== null && <Badge tone="warning">over {formatInt(threshold)}</Badge>}{q.isDlq && <Badge tone="danger">DLQ</Badge>}{isIdle && <Badge>idle</Badge>}<QueueFeatureBadges row={q}/></Row>}
          trailing={<Row gap="sm" align="center"><KitBox className="d-row-menu"><MenuButton id={'queue-watch:'+q.key} icon="more" accessibleLabel={'Actions for '+q.name} items={[watchMenu(q.vhost,q.name)]}/></KitBox>{q.messages > 0 && samples.length > 1 && <KitBox className="f1-depth-trend" tooltip={trend > 0 ? "Depth increasing" : trend < 0 ? "Depth decreasing" : "Depth unchanged"}><Text size="xs" muted tone={tone}>{trend > 0 ? "▲" : trend < 0 ? "▼" : "–"}</Text></KitBox>}<KitBox className="d-queue-number"><Text weight="semibold" tone={tone} muted={!q.messages}>{formatInt(q.messages)}</Text></KitBox></Row>}
          onPress={()=>onOpen(q.vhost,q.name)}/>
          <KitBox className="f1-depth-meter"><KitBox className="d-thin-bar"><Progress label="Queue depth" labelHidden value={maxDepth ? q.messages / maxDepth * 100 : 0}/></KitBox>
            {threshold !== null && maxDepth > 0 && threshold <= maxDepth && s.metric === 'messages' && <KitBox className="f1-depth-tick"><Progress label="Threshold" labelHidden value={threshold / maxDepth * 100}/></KitBox>}
          </KitBox></KitBox>
      })}
      {!rows.length && <Text muted>No matching queues.</Text>}
      <KitBox className="f1-list-footer" direction="row" align="center" justify="between" wrap><Text muted size="xs">{rows.length} of {s.queueCount} queues</Text>{footer}</KitBox>
    </KitBox>
  </KitBox>
}
