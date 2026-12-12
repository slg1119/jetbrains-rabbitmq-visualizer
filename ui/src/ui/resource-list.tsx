import { atom, read, set, Input, Text, Row, Skeleton, Progress, type OrcaNode, type TableSort } from 'orca'
import type { ListResult } from '../console-model'
import { bindingCount } from './topology'
import { formatBytes } from '../model'
import { Badge, ChipGroup, KitBox, ListRow, MenuButton, Spark, type KitTone } from './kit'

const search = atom('')
const exchangeFilter = atom('all')
const choices = ['all', 'topic', 'direct', 'fanout', 'built-in'] as const
const builtin = (name: string) => !name || name.startsWith('amq.')
const number = (n: number) => n.toLocaleString()
const rate = (n: number) => n ? n.toLocaleString(undefined, { minimumFractionDigits: 1, maximumFractionDigits: 1 }) : '–'
const history = new Map<string, { at: number; rate: number }[]>()
let lastList: ListResult | null = null
function connectedSince(at: number) {
  const minutes = Math.floor(Math.max(0, Date.now() - at) / 60_000)
  const hours = Math.floor(minutes / 60)
  return hours ? `${hours} h ${minutes % 60} min ago` : `${minutes} min ago`
}
function sampleExchanges(list: ListResult | null) {
  if (list?.kind !== 'exchanges' || list === lastList) return
  lastList = list
  const at = Date.now()
  const keys = new Set(list.rows.map(r => JSON.stringify([r.vhost,r.name])))
  for (const key of history.keys()) if (!keys.has(key)) history.delete(key)
  for (const r of list.rows) {
    const key = JSON.stringify([r.vhost,r.name])
    history.set(key, [...(history.get(key) ?? []).filter(p => p.at > at - 900000), {at, rate:r.inRate}].slice(-900))
  }
}
export function resetExchangeHistory() { history.clear(); lastList = null }
export function resetResourceFilters() { set(search, ''); set(exchangeFilter, 'all') }

export function ResourceList({ kind, list, busy, sort, onSort, onPick, selected, selectedContent, footer }: {
  kind: string; list: ListResult | null; busy: boolean; sort: TableSort; onSort: (v: TableSort) => void;
  onPick?: (key: string | undefined) => void; selected?: string | null; selectedContent?: OrcaNode; footer?: OrcaNode
}) {
  const data = list?.kind === kind && list.kind !== 'vhosts' ? list : null
  sampleExchanges(list)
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
  return <KitBox className="d-resource-screen" gap="sm">
    <Row align="center" gap="sm"><KitBox grow><Input label={kind === 'connections' ? 'Filter by app, user or host' : 'Filter '+kind} labelHidden placeholder={kind === 'connections' ? 'Filter by app, user or host' : 'Filter '+kind} type="search" value={read(search)} onChange={v=>set(search,v)}/></KitBox>{kind !== 'exchanges' && <Text muted size="xs">{count}</Text>}</Row>
    {kind === 'exchanges' && <ChipGroup options={choices.map(value=>({value,label:value === 'built-in' ? 'Built-in' : value[0].toUpperCase()+value.slice(1),count:rows.filter(r=>value==='built-in'?builtin(r.name):!builtin(r.name)&&(value==='all'||'type' in r&&r.type===value)).length}))} value={filter} onChange={v=>set(exchangeFilter,v)}/>}
    <KitBox className={`d-resource-list d-resource-${kind} f1-panel`} gap="none">
      <KitBox className="d-resource-header" direction="row" align="center" gap="md">
        <KitBox grow><MenuButton label={columns[0][1]} accessibleLabel="Sort list" items={[...columns,...other.map(k=>[k,k])].map(([key,label])=>({label,checked:sort.column===key,onPress:()=>onSort({column:key,direction:sort.column===key&&sort.direction==='asc'?'desc':'asc'})}))}/></KitBox>
        <KitBox className="d-resource-numbers" direction="row" gap="none">{kind === 'exchanges' && <Text muted size="xs">Trend</Text>}{columns.slice(1).map(([key,label])=><MenuButton label={label} id={kind+key} items={['asc','desc'].map(direction=>({label:direction==='asc'?'Ascending':'Descending',checked:sort.column===key&&sort.direction===direction,onPress:()=>onSort({column:key,direction:direction as 'asc'|'desc'})}))}/>)}</KitBox>
      </KitBox>
      {busy && !rows.length ? <Skeleton shape="block" label={'Loading '+kind}/> : !visible.length ? <Text muted>No matching rows.</Text> : visible.map(r=>{
        const key = JSON.stringify([r.vhost,r.name])
        let title = r.name || '(AMQP default)', meta = r.vhost, tone: KitTone = 'success', badges: ReturnType<typeof Badge> | null = null, values: string[] = [], units: string[] = [], near = false
        if ('inRate' in r) {
          const count = bindingCount(r.vhost,r.name)
          meta = [count == null ? '' : `${count} binding${count===1?'':'s'}`,r.vhost === '/' ? '' : r.vhost,r.durable?'durable':'transient',r.autoDelete?'auto-delete':'',r.internal?'internal':''].filter(Boolean).join(' · ')
          badges = <KitBox className={`d-topo-type d-topo-type-${r.type}`}><Badge tone="neutral">{r.type}</Badge></KitBox>
          values = [rate(r.inRate),rate(r.outRate)]; units = [r.inRate ? '/s' : '',r.outRate ? '/s' : '']
        } else if ('recvRate' in r) {
          title = r.client || r.name
          meta = [r.user,r.peer,r.vhost === '/' ? '' : r.vhost].filter(Boolean).join(' · ')
          tone = ['flow','blocked','blocking'].includes(r.state) ? 'warning' : r.state==='running' ? 'success' : 'neutral'
          const idle = r.idleSince ? Math.max(0, Math.floor((Date.now() - Date.parse(r.idleSince))/3600000)) : 0
          if (idle >= 1 && tone !== 'warning') tone = 'neutral'
          badges = tone==='warning'?<Badge tone="warning">flow control</Badge>:idle>=1?<Badge>idle {idle} h</Badge>:r.state&&r.state!=='running'?<Badge>{r.state}</Badge>:null
          values = [number(r.channels),r.recvRate ? formatBytes(r.recvRate)+'/s' : '–',r.sendRate ? formatBytes(r.sendRate)+'/s' : '–']
        } else if ('prefetch' in r) {
          near = r.prefetch > 0 && r.unacked >= .6*r.prefetch
          meta = [r.user,r.vhost === '/' ? '' : r.vhost,r.connection].filter(Boolean).join(' · ')
          tone = near?'warning':r.state==='running'?'success':'neutral'
          badges = near?<Badge tone="warning">near prefetch</Badge>:null
          values = [r.prefetch?number(r.prefetch):'–',number(r.unacked),number(r.consumers),rate(r.ackRate||r.publishRate||r.deliverRate)]; units = ['', '', '', r.ackRate ? 'ack/s' : r.publishRate ? 'pub/s' : r.deliverRate ? 'del/s' : '']
        }
        return <KitBox gap="none" tooltip={[title, meta].filter(Boolean).join(' · ')} className={`d-resource-row d-chart-tone-${tone}${selected===key?' selected':''}`}><ListRow title={title} meta={meta} badges={badges} onPress={onPick?()=>onPick(selected===key?undefined:key):undefined} trailing={<KitBox className="d-resource-numbers" direction="row" gap="none">{kind === 'exchanges' && <KitBox className="d-exchange-spark">{(history.get(key)?.length ?? 0) < 2 ? <KitBox className="d-exchange-spark-empty" tooltip="Not enough history samples"/> : <Spark values={(history.get(key) ?? []).map(p=>p.rate)}/> }</KitBox>}{values.map((v,i)=><KitBox gap="none" className={`d-resource-number${kind === 'channels' && i === 3 ? ' stacked' : ''}`}><Text size="xs" muted={v==='–'} tone={near && i===1?'warning':undefined}>{v}</Text>{units[i] && <Text muted size="xs">{units[i]}</Text>}</KitBox>)}</KitBox>}/>
          {'prefetch' in r && <KitBox className="f1-depth-row"><KitBox className="d-thin-bar"><Progress label="Unacked of prefetch" labelHidden value={r.prefetch > 0 ? r.unacked/r.prefetch*100 : 0}/></KitBox></KitBox>}
          {selected===key && selectedContent && <KitBox className="f1-list-selected">
            {'recvRate' in r && <Text muted size="xs">{['vhost ' + r.vhost, r.protocol, r.connectedAt > 0 ? 'connected ' + connectedSince(r.connectedAt) : ''].filter(Boolean).join(' · ')}</Text>}
            {selectedContent}
          </KitBox>}
        </KitBox>
      })}
      {kind === 'connections' && selectedContent && !visible.some(r=>JSON.stringify([r.vhost,r.name])===selected) && <KitBox className="f1-list-selected">{selectedContent}</KitBox>}
      {kind === 'channels' && <KitBox className="f1-list-footer" direction="row" justify="between" align="center" wrap><Text muted size="xs">unacked of prefetch</Text><Text muted size="xs">{visible.length} of {rows.length} channels</Text></KitBox>}
      {footer && <KitBox className="f1-list-footer">{footer}</KitBox>}
    </KitBox>
  </KitBox>
}
