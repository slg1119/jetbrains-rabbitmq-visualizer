import { atom, read, set, plugin, settings, secrets, Stack, Row, Grid, Box, Heading, Text, Badge, IconButton, Button, Input, Switch, Table, Callout, Progress, Code, RelativeTime, Collapsible, Skeleton, KeyValue, Tabs, Tab, Select, Link, type PanelContext, type TableSort } from 'orca'
import { DEFAULT_CONFIG, emptySnapshot, errorSnapshot, formatCompact, formatRate, formatBytes, formatInt, sparkline, hostOf, type Snapshot, type QueueRow } from './model'

import type { ListResult, ListKind, QueueDetail, ExchangeDetail } from './console-model'
import { QueueDetails, ExchangeDetails } from './ui/details'
import { readOnly, disarm, disposeActions, applyCheckSeed, QueueActions, PublishForm, AddQueue, CloseConnection } from './ui/actions'
import { Overview } from './ui/overview'
import { setupWatchlist, setWatchlistProfile } from './ui/watchlist'
import { ProfileHeader, ProfilesSection, setupProfiles } from './ui/profiles'
import { passwordKey } from './profiles'
import { TopologyView, loadTopology, expandTopologyOnLoad } from './ui/topology'
import { AdminView, loadAdmin } from './ui/admin'
import { FlowView } from './ui/flow'
import type { Target } from './topology-model'

const tab = atom('activeTab', 'overview', {persist:'plugin'})
const interval = atom('refreshInterval', '5', {persist:'plugin'})
const selectedQueue = atom<{vhost:string;name:string} | null>('selectedQueue',null,{persist:'plugin'})
const selectedExchange = atom<{vhost:string;name:string} | null>('selectedExchange',null)
const listData = atom<ListResult | null>('listData',null)
const queueData = atom<QueueDetail | null>('queueData',null)
const exchangeData = atom<ExchangeDetail | null>('exchangeData',null)
const updated = atom('updated',0)
const listSort = atom<TableSort>('listSort',{column:'name',direction:'asc'})
const selectedConnection = atom<string | null>('selectedConnection',null)
let context: PanelContext | undefined
let pending = false
let generation = 0
let lastTick = 0
let previousVisible = false
const listKinds = ['connections','channels','exchanges']
const snapshot = atom<Snapshot>('snapshot', emptySnapshot(DEFAULT_CONFIG.url))
const filter = atom('filter', '', { persist: 'plugin' })
const hideEmpty = atom('hideEmpty', false, { persist: 'plugin' })
const sort = atom<TableSort>('sort', { column: 'ready', direction: 'desc' }, { persist: 'plugin' })
const password = atom('')
const url = atom(DEFAULT_CONFIG.url)
const username = atom(DEFAULT_CONFIG.username)
const issue = atom('')
const busy = atom(false)

async function refresh(initial = false) {
  if (pending || context?.signal.aborted) return
  pending = true
  const current = generation
  const view = read(tab)
  set(busy, true)
  try {
    if (initial && (view !== 'overview' && view !== 'queues' || view === 'queues' && read(selectedQueue))) {
      const overview = await plugin.request('rmq.snapshot')
      if (context?.signal.aborted || generation !== current) return
      showSnapshot(overview)
    }
    if (view === 'topology' || view === 'admin') {
      await (view === 'topology' ? loadTopology() : loadAdmin())
      if (!context?.signal.aborted && generation === current) { set(updated,Date.now()); set(issue,'') }
      return
    }
    const q = view === 'queues' && read(selectedQueue)
    const x = view === 'exchanges' && read(selectedExchange)
    const result = q ? await plugin.request('rmq.queue',q) :
      x ? await plugin.request('rmq.exchange',x) :
      listKinds.includes(view) ? await plugin.request('rmq.list',{kind:view as ListKind}) :
      await plugin.request(initial ? 'rmq.snapshot' : 'rmq.refresh')
    if (context?.signal.aborted || generation !== current) return
    if (q) set(queueData,result as QueueDetail)
    else if (x) set(exchangeData,result as ExchangeDetail)
    else if (listKinds.includes(view)) set(listData,result as ListResult)
    else showSnapshot(result as Snapshot)
    set(updated,Date.now())
    set(issue,'')
  } catch (e) {
    if (!context?.signal.aborted && generation === current) {
      set(issue,String(e))
      if (read(snapshot).status === 'idle' && ['overview','queues'].includes(view)) set(snapshot,errorSnapshot(read(snapshot),read(url),String(e),Date.now()))
    }
  } finally {
    pending = false
    lastTick = Date.now()
    if (!context?.signal.aborted) {
      set(busy,false)
      if (generation !== current) void refresh()
    }
  }
}
function navigate(action:()=>void) {
  generation++
  disarm()
  action()
  set(issue,'')
  void refresh()
}
/** Opens a queue or exchange detail from another tab (Topology). */
function openTarget(t: Target) {
  navigate(()=>{
    set(listData,null);set(selectedConnection,null);set(listSort,{column:'name',direction:'asc'})
    if (t.kind==='queue') {set(tab,'queues');set(selectedExchange,null);set(selectedQueue,{vhost:t.vhost,name:t.name});set(queueData,null)}
    else {set(tab,'exchanges');set(selectedQueue,null);set(selectedExchange,{vhost:t.vhost,name:t.name});set(exchangeData,null)}
  })
}
/** Reloads the current view after a management action, discarding any refresh already in flight. */
function reload() {
  generation++
  void refresh()
}
async function connection() {
  const values = await settings.get()
  // A saved or detected profile overrides the settings (src/profiles.ts); the worker enforces readOnly either way.
  const p = read(snapshot).profile
  const profile = p && p.kind !== 'default' ? p : null
  set(readOnly, profile ? profile.readOnly : values.readOnly === true)
  set(url, profile ? profile.url : typeof values.url === 'string' ? values.url : DEFAULT_CONFIG.url)
  set(username, profile ? profile.username : typeof values.username === 'string' ? values.username : DEFAULT_CONFIG.username)
}
let shownProfile = ''
/** Sets the snapshot and, when its profile changed, the read-only flag, URL, user and watchlist key. */
function showSnapshot(value: Snapshot) {
  set(snapshot, value)
  const p = value.profile
  const key = p ? JSON.stringify([p.id, p.readOnly, p.url, p.username]) : ''
  if (!p || key === shownProfile) return
  shownProfile = key
  setWatchlistProfile(p.id)
  void connection().catch(e => set(issue, String(e)))
}
/** After switching profile: views of the old broker's objects no longer apply. */
function profileChanged() {
  navigate(()=>{set(listData,null);set(selectedQueue,null);set(selectedExchange,null);set(selectedConnection,null);set(queueData,null);set(exchangeData,null)})
}
async function changePassword(clear: boolean) {
  const p = read(snapshot).profile
  const key = passwordKey(p?.kind === 'saved' ? p.id : 'default')
  try {
    if (clear) await secrets.delete(key)
    else await secrets.set(key, read(password))
    set(password, '')
    await refresh(false)
  } catch (e) { set(issue, String(e)) }
}
export function setup(ctx: PanelContext) {
  context = ctx
  pending = false
  previousVisible = read(ctx.visible)
  ctx.subscriptions.push(plugin.on('rmq.updated', value => {
    if (read(interval) !== '0' && read(ctx.visible)) {
      showSnapshot(value)
      if (value.status === 'ok' && read(tab)==='overview') set(issue,'')
      if (read(tab) === 'overview' || (read(tab) === 'queues' && !read(selectedQueue))) set(updated,value.fetchedAt)
    }
  }))
  ctx.subscriptions.push(settings.onDidChange(() => { void connection().catch(e => set(issue, String(e))) }))
  ctx.subscriptions.push(setupWatchlist())
  ctx.subscriptions.push(setupProfiles())
  if (applyCheckSeed()?.expandTopology) expandTopologyOnLoad()
  shownProfile = ''
  void connection().catch(e => set(issue, String(e)))
  // A live worker can briefly be restarting during panel setup; retry on the next tick.
  void refresh(true)
  const timer = setInterval(() => {
    const visible = read(ctx.visible)
    const seconds = Number(read(interval))
    if (visible && seconds > 0 && (!previousVisible || Date.now() - lastTick >= seconds*1000)) void refresh()
    previousVisible = visible
  }, 250)
  return () => { clearInterval(timer); disposeActions() }
}

const columns = [
  { key: 'name', label: 'Queue', minWidth: 'md', sortable: true },
  { key: 'vhost', label: 'Vhost', hideBelow: 'md', sortable: true },
  { key: 'ready', label: 'Ready', align: 'end', sortable: true },
  { key: 'unacked', label: 'Unacked', align: 'end', sortable: true },
  { key: 'consumers', label: 'Consumers', align: 'end', sortable: true },
  { key: 'publishRate', label: 'In/s', hideBelow: 'sm', align: 'end', sortable: true },
  { key: 'deliverRate', label: 'Out/s', hideBelow: 'sm', align: 'end', sortable: true }
] as const

export default function Panel() {
  const s = read(snapshot)
  const order = read(sort)
  const term = read(filter).toLowerCase()
  const rows = s.queues.filter(q => (!read(hideEmpty) || q.messages > 0) && (q.name.toLowerCase().includes(term) || q.vhost.toLowerCase().includes(term)))
    .sort((a,b) => {
      const x = a[order.column as keyof QueueRow], y = b[order.column as keyof QueueRow]
      return (typeof x === 'number' && typeof y === 'number' ? x-y : String(x).localeCompare(String(y))) * (order.direction === 'asc' ? 1 : -1)
    })
  const openQueue = (key: string) => {
    const q = rows.find(r=>r.key===key)
    if (q) navigate(()=>{set(selectedQueue,{vhost:q.vhost,name:q.name});set(queueData,null)})
  }
  const list = read(listData)
  const kind = read(tab)
  const listRows = list?.kind === kind ? list.rows : []
  const listColumns = kind === 'connections' ? ['name','user','vhost','peer','client','state','channels','protocol','recvRate','sendRate','connectedAt'] :
    kind === 'channels' ? ['name','user','vhost','connection','state','consumers','prefetch','unacked','publishRate','deliverRate','ackRate'] :
    ['name','vhost','type','durable','autoDelete','internal','inRate','outRate']
  const orderedList = [...listRows].sort((a,b)=>{
    const sort = read(listSort), x = (a as Record<string,unknown>)[sort.column], y = (b as Record<string,unknown>)[sort.column]
    return (typeof x==='number' && typeof y==='number' ? x-y : String(x).localeCompare(String(y))) * (sort.direction==='asc'?1:-1)
  })
  const openExchange = (key:string) => {
    if (list?.kind !== 'exchanges') return
    const x = list.rows.find(r=>JSON.stringify([r.vhost,r.name])===key)
    if (x) navigate(()=>{set(selectedExchange,{vhost:x.vhost,name:x.name});set(exchangeData,null)})
  }
  const ro = read(readOnly)
  const pickable = kind==='exchanges' || kind==='connections' && !ro
  const connectionRows = list?.kind === 'connections' ? list.rows : []
  const pickedConnection = kind==='connections' && !ro ? connectionRows.find(r=>JSON.stringify([r.vhost,r.name])===read(selectedConnection)) : undefined
  const onListSelection = (key: string | undefined) => {
    if (kind==='connections') { disarm(); set(selectedConnection,key ?? null) }
    else if (key) openExchange(key)
  }
  const listTable = <Table label={kind} columns={listColumns.map((key,i)=>({key,label:key.replace(/([A-Z])/g,' $1').replace(/^./,c=>c.toUpperCase()),sortable:true,hideBelow:i>4?'md':undefined}))}
    rows={orderedList.map(r=>{
      const cells: Record<string,string|number|boolean|null> = {}
      for (const key of listColumns) {
        const v = (r as Record<string,unknown>)[key]
        cells[key] = key==='name' && kind==='exchanges' && !v ? '(AMQP default)' : typeof v==='number'||typeof v==='boolean'||typeof v==='string' ? v : null
      }
      return {key:JSON.stringify(['vhost' in r ? r.vhost : '',r.name]),cells}
    })} sort={read(listSort)} onSortChange={v=>set(listSort,v)} selectionMode={pickable?'single':'none'} selected={kind==='connections' && pickedConnection ? [JSON.stringify([pickedConnection.vhost,pickedConnection.name])] : undefined} onSelectionChange={({keys})=>onListSelection(keys[0])} onRowAction={({key})=>onListSelection(key)} loading={read(busy) && !listRows.length} emptyText="No rows." maxHeight="lg"/>
  return <Stack gap="md">
    <Row justify="between">
      <Heading>RabbitMQ</Heading>
      <Row gap="xs">
        <Badge tone={s.status === 'idle' ? 'neutral' : s.level === 'ok' ? 'success' : s.level}>{s.status === 'idle' ? 'Loading' : s.status === 'error' ? 'Down' : s.level === 'ok' ? 'OK' : s.level === 'danger' ? 'Critical' : 'Warning'}</Badge>
        <IconButton icon="refresh" label="Refresh now" disabled={read(busy)} onPress={()=>refresh()}/>
      </Row>
    </Row>
    <Row wrap><Select label="Auto refresh" value={read(interval)} options={['0','2','5','10','30','60'].map(v=>({value:v,label:v==='0'?'Off':`Every ${v} s`}))} onChange={v=>{set(interval,v);if(v!=='0') void refresh()}}/><Link href={read(url)}>Open Management UI</Link></Row>
    <ProfileHeader snapshot={s} onChanged={profileChanged}/>
    {read(updated)>0?<Text muted size="xs">Updated <RelativeTime at={read(updated)}/></Text>:null}
    <Text muted size="xs">{[s.cluster, s.version, hostOf(s.url)].filter(Boolean).join(' · ')}</Text>
    {s.status === 'error' ? <Callout tone="danger" title="Connection failed"><Text>{s.error}</Text><Text muted>Check URL/user in Settings → Plugins → RabbitMQ Visualizer, or set the password below.</Text></Callout> : null}
    {read(issue) ? <Callout tone="danger">{read(issue)}</Callout> : null}
    <Tabs label="RabbitMQ views" value={kind} onChange={v=>navigate(()=>{set(tab,v);set(listData,null);set(selectedQueue,null);set(selectedExchange,null);set(selectedConnection,null);set(listSort,{column:'name',direction:'asc'})})}>
    <Tab value="overview" label="Overview">
    {kind === 'overview' ? <Overview snapshot={s}/> : null}
    </Tab>
    <Tab value="flow" label="Flow">{kind==='flow'?<FlowView/>:null}</Tab>
    <Tab value="connections" label="Connections">{kind==='connections'?<Stack gap="md">{listTable}{pickedConnection?<CloseConnection name={pickedConnection.name} label={pickedConnection.client || pickedConnection.name} onDone={()=>{set(selectedConnection,null);reload()}}/>:!ro && connectionRows.length?<Text muted size="xs">Select a connection to close it.</Text>:null}</Stack>:null}</Tab>
    <Tab value="channels" label="Channels">{kind==='channels'?listTable:null}</Tab>
    <Tab value="exchanges" label="Exchanges">{kind==='exchanges' ? read(selectedExchange) ? <Stack gap="md"><Button variant="ghost" onPress={()=>navigate(()=>set(selectedExchange,null))}>← Exchanges</Button>{read(exchangeData)?<Stack gap="md"><ExchangeDetails detail={read(exchangeData)!}/>{ro?null:read(exchangeData)!.internal?<Text muted size="xs">Internal exchanges do not accept published messages.</Text>:<PublishForm vhost={read(exchangeData)!.vhost} exchange={read(exchangeData)!.name} onDone={reload}/>}</Stack>:read(issue)?null:<Skeleton shape="block" label="Loading exchange"/>}</Stack>:listTable:null}</Tab>
    <Tab value="queues" label="Queues">{kind==='queues' ? read(selectedQueue) ? <Stack gap="md"><Button variant="ghost" onPress={()=>navigate(()=>set(selectedQueue,null))}>← Queues</Button>{read(queueData)?<Stack gap="md"><QueueDetails detail={read(queueData)!}/>{ro?null:<QueueActions vhost={read(queueData)!.vhost} queue={read(queueData)!.name} messages={read(queueData)!.messages} onChanged={reload} onDeleted={()=>navigate(()=>{set(selectedQueue,null);set(queueData,null)})}/>}</Stack>:read(issue)?null:<Skeleton shape="block" label="Loading queue"/>}</Stack>:<Stack gap="md">
      <Heading level={2}>Queues</Heading>
      {ro?null:<AddQueue onDone={reload}/>}
      <Input label="Filter queues" type="search" value={read(filter)} onChange={v => set(filter,v)}/>
      <Switch label="Hide empty" checked={read(hideEmpty)} onChange={v => set(hideEmpty,v)}/>
      <Text muted size="xs">{rows.length} of {s.queueCount} queues</Text>
      <Table label="Queues" columns={[...columns]} rows={rows.map(q => ({key:q.key,cells:{name:q.name+(q.isDlq?' (DLQ)':''),vhost:q.vhost,ready:q.ready,unacked:q.unacked,consumers:q.consumers,publishRate:formatRate(q.publishRate),deliverRate:formatRate(q.deliverRate)}}))} sort={order} onSortChange={v => set(sort,v)} emptyText="No matching queues." maxHeight="lg" selectionMode="single" onSelectionChange={({keys})=>openQueue(keys[0])} onRowAction={({key})=>openQueue(key)}/>
    </Stack>:null}</Tab>
    <Tab value="topology" label="Topology">{kind==='topology'?<TopologyView onOpen={openTarget} failed={!!read(issue)}/>:null}</Tab>
    <Tab value="admin" label="Admin">{kind==='admin'?<AdminView/>:null}</Tab>
    </Tabs>
    <ProfilesSection snapshot={s} onChanged={profileChanged}/>
    <Collapsible title="Connection" defaultOpen={s.status === 'error'}>
      <KeyValue items={[{label:'Profile',value:s.profile?.name ?? 'Default'},{label:'URL',value:read(url)},{label:'Username',value:read(username)}]}/>
      <Input label="Password" type="password" value={read(password)} onChange={v => set(password,v)}/>
      <Row wrap><Button onPress={() => changePassword(false)}>Save password</Button><Button variant="outline" onPress={() => changePassword(true)}>Clear</Button></Row>
    </Collapsible>
  </Stack>
}
