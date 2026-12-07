import { atom, read, set, Input, Stack, Text, Row, Skeleton, type TableSort } from 'orca'
import type { ListResult } from '../console-model'
import { formatBytes } from '../model'
import { Badge, ChipGroup, KitBox, ListRow, MenuButton, type KitTone } from './kit'

const search = atom('')
const exchangeFilter = atom('all')
const choices = ['all', 'topic', 'direct', 'fanout', 'built-in'] as const
const builtin = (name: string) => !name || name.startsWith('amq.')
const number = (n: number) => n.toLocaleString()
const rate = (n: number, unit = '/s') => n ? n.toLocaleString(undefined, { maximumFractionDigits: 1 }) + unit : '–'
export function resetResourceFilters() { set(search, ''); set(exchangeFilter, 'all') }

export function ResourceList({ kind, list, busy, sort, onSort, onPick, selected }: {
  kind: string; list: ListResult | null; busy: boolean; sort: TableSort; onSort: (v: TableSort) => void;
  onPick?: (key: string | undefined) => void; selected?: string | null
}) {
  const data = list?.kind === kind && list.kind !== 'vhosts' ? list : null
  const rows = data?.rows ?? []
  const term = read(search).trim().toLowerCase()
  const filter = read(exchangeFilter)
  const columns = kind === 'connections' ? [['name','Connection'],['channels','Ch'],['recvRate','In'],['sendRate','Out']]
    : kind === 'channels' ? [['name','Channel'],['prefetch','Prefetch'],['unacked','Unacked'],['consumers','Cons'],['ackRate','Rate']]
    : [['name','Exchange'],['inRate','In'],['outRate','Out']]
  const other = kind === 'connections' ? ['user','vhost','peer','client','state','protocol','connectedAt'] : kind === 'channels' ? ['user','vhost','connection','state','publishRate','deliverRate'] : ['vhost','type','durable','autoDelete','internal']
  const visible = rows.filter(r => Object.values(r).some(v => typeof v === 'string' && v.toLowerCase().includes(term)) &&
    (kind !== 'exchanges' || filter === 'all' && !builtin(r.name) || filter === 'built-in' && builtin(r.name) || 'type' in r && filter === r.type && !builtin(r.name)))
    .sort((a,b) => {
      const x = (a as Record<string,unknown>)[sort.column], y = (b as Record<string,unknown>)[sort.column]
      return (typeof x === 'number' && typeof y === 'number' ? x-y : String(x).localeCompare(String(y))) * (sort.direction === 'asc' ? 1 : -1)
    })
  const count = kind === 'channels' ? `${rows.length} open · ${rows.reduce((n,r)=>n+('unacked' in r?r.unacked:0),0)} unacked` : kind === 'connections' ? `${rows.length} open` : `${visible.length} exchanges`
  return <Stack gap="sm">
    <Row align="center" gap="sm"><KitBox grow><Input label={kind === 'connections' ? 'Filter by app, user or host' : 'Filter '+kind} labelHidden placeholder={kind === 'connections' ? 'Filter by app, user or host' : 'Filter '+kind} type="search" value={read(search)} onChange={v=>set(search,v)}/></KitBox><Text muted size="xs">{count}</Text></Row>
    {kind === 'exchanges' && <ChipGroup options={choices.map(value=>({value,label:value === 'built-in' ? 'Built-in' : value[0].toUpperCase()+value.slice(1),count:rows.filter(r=>value==='built-in'?builtin(r.name):!builtin(r.name)&&(value==='all'||'type' in r&&r.type===value)).length}))} value={filter} onChange={v=>set(exchangeFilter,v)}/>}
    <KitBox className={`d-resource-list d-resource-${kind}`} gap="none">
      <KitBox className="d-resource-header" direction="row" align="center" gap="md">
        <KitBox grow><MenuButton label={columns[0][1]} accessibleLabel="Sort list" items={[...columns,...other.map(k=>[k,k])].map(([key,label])=>({label,checked:sort.column===key,onPress:()=>onSort({column:key,direction:sort.column===key&&sort.direction==='asc'?'desc':'asc'})}))}/></KitBox>
        <KitBox className="d-resource-numbers" direction="row" gap="none">{columns.slice(1).map(([key,label])=><MenuButton label={label} id={kind+key} items={['asc','desc'].map(direction=>({label:direction==='asc'?'Ascending':'Descending',checked:sort.column===key&&sort.direction===direction,onPress:()=>onSort({column:key,direction:direction as 'asc'|'desc'})}))}/>)}</KitBox>
      </KitBox>
      {busy && !rows.length ? <Skeleton shape="block" label={'Loading '+kind}/> : !visible.length ? <Text muted>No matching rows.</Text> : visible.map(r=>{
        const key = JSON.stringify([r.vhost,r.name])
        let title = r.name || '(AMQP default)', meta = r.vhost, tone: KitTone = 'success', badges: ReturnType<typeof Badge> | null = null, values: string[] = []
        if ('inRate' in r) {
          meta = [r.vhost,r.durable?'durable':'transient',r.autoDelete?'auto-delete':'',r.internal?'internal':''].filter(Boolean).join(' · ')
          badges = <Badge tone="neutral">{r.type}</Badge>
          values = [rate(r.inRate),rate(r.outRate)]
        } else if ('recvRate' in r) {
          title = r.client || r.name
          meta = [r.user,r.peer,r.vhost].filter(Boolean).join(' · ')
          tone = ['flow','blocked','blocking'].includes(r.state) ? 'warning' : r.state==='running' ? 'success' : 'neutral'
          const idle = r.idleSince ? Math.max(0, Math.floor((Date.now() - Date.parse(r.idleSince))/3600000)) : 0
          if (idle >= 1 && tone !== 'warning') tone = 'neutral'
          badges = tone==='warning'?<Badge tone="warning">flow control</Badge>:idle>=1?<Badge>idle {idle} h</Badge>:r.state&&r.state!=='running'?<Badge>{r.state}</Badge>:null
          values = [number(r.channels),r.recvRate ? formatBytes(r.recvRate)+'/s' : '–',r.sendRate ? formatBytes(r.sendRate)+'/s' : '–']
        } else if ('prefetch' in r) {
          const near = r.prefetch > 0 && r.unacked >= .8*r.prefetch
          meta = [r.user,r.vhost,r.connection].filter(Boolean).join(' · ')
          tone = near?'warning':r.state==='running'?'success':'neutral'
          badges = near?<Badge tone="warning">near prefetch</Badge>:null
          values = [r.prefetch?number(r.prefetch):'–',number(r.unacked),number(r.consumers),rate(r.ackRate||r.publishRate||r.deliverRate,r.ackRate?' ack/s':r.publishRate?' pub/s':'/s')]
        }
        return <KitBox className={`d-resource-row d-chart-tone-${tone}${selected===key?' selected':''}`}><ListRow title={title} meta={meta} badges={badges} onPress={onPick?()=>onPick(selected===key?undefined:key):undefined} trailing={<KitBox className="d-resource-numbers" direction="row" gap="none">{values.map(v=>{const parts=v.split(' ');return <KitBox gap="none" className="d-resource-number"><Text size="xs">{parts[0]}</Text>{parts.length>1?<Text muted size="xs">{parts.slice(1).join(' ')}</Text>:null}</KitBox>})}</KitBox>}/></KitBox>
      })}
    </KitBox>
  </Stack>
}
