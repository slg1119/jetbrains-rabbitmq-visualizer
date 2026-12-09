import { setupReplay } from './ui/replay'
import { ideCapabilities } from './ui/ide'
import { atom, read, set, plugin, settings, secrets, Stack, Row, Text, Button, Input, Table, Callout, Collapsible, Skeleton, KeyValue, Tab, type PanelContext, type TableSort } from 'orca'
import { DEFAULT_CONFIG, emptySnapshot, errorSnapshot, type Snapshot } from './model'

import type { ListResult, ListKind, QueueDetail, ExchangeDetail } from './console-model'
import { AddExchange } from './ui/topology-actions'
import { QueueDetails, QueueBadges, ExchangeDetails, ExchangeBadges } from './ui/details'
import { readOnly, clearQueueShapes, disarm, disposeActions, applyCheckSeed, QueueActions, GetMessages, fetchedMessages, resetPeekGuard, tickPurgeClock, PublishForm, AddQueue, CloseConnection } from './ui/actions'
import { Overview } from './ui/overview'
import { appendQueueHistory, emptyQueueHistory, queueThreshold } from './ui/overview-model'
import { setupWatchlist, setWatchlistProfile } from './ui/watchlist'
import { ProfilesSection, setupProfiles } from './ui/profiles'
import { passwordKey } from './profiles'
import { TopologyView, loadTopology, expandTopologyOnLoad, resetTopologyData, topologyNeedsRefresh } from './ui/topology'
import { AdminView, loadAdmin } from './ui/admin'
import { ClusterView } from './ui/cluster'
import type { ClusterView as ClusterData } from './cluster-model'
import { FlowView } from './ui/flow'
import type { Target } from './topology-model'
import { ShellHeader, ShellTabs, ShellFooter, VIEWS, viewAvailable } from './ui/shell'
import { KitBox, MenuButton, Button as KitButton } from './ui/kit'
import { DeathHeader, DeathBadges, DeathReasons, loadDeathSummary, loadRedriveTargets, MoveMessages, Redrive, SqsRedrive, watchSqsMoveTasks, stopSqsMoveTasks } from './ui/redrive'
import { MfaPrompt, setupMfa } from './ui/mfa'
import { SqsDeathReasons } from './ui/message-search'
import { QueuesList } from './ui/queues'
import { ResourceList, resetResourceFilters, resetExchangeHistory } from './ui/resource-list'

const sheet = atom<'profiles' | 'connection' | null>(null)
const tab = atom('activeTab', 'overview', {persist:'plugin'})
const interval = atom('refreshInterval', '5', {persist:'plugin'})
const selectedQueue = atom<{vhost:string;name:string} | null>('selectedQueue',null,{persist:'plugin'})
const selectedExchange = atom<{vhost:string;name:string} | null>('selectedExchange',null)
const clusterData = atom<ClusterData | null>(null)
const listData = atom<ListResult | null>('listData',null)
const dlqExtra=atom('')
const queueData = atom<QueueDetail | null>('queueData',null)
const exchangeData = atom<ExchangeDetail | null>('exchangeData',null)
const updated = atom('updated',0)
const defaultListSort = (kind: string): TableSort => kind === 'exchanges' ? {column:'inRate',direction:'desc'} : {column:'name',direction:'asc'}
const listSort = atom<TableSort>('listSort',defaultListSort('overview'))
const selectedConnection = atom<string | null>('selectedConnection',null)
let context: PanelContext | undefined
let pending = false
let profileNeedsSnapshot = false
let generation = 0
let lastTick = 0
let previousVisible = false
const listKinds = ['connections','channels','exchanges']
const snapshot = atom<Snapshot>('snapshot', emptySnapshot(DEFAULT_CONFIG.url))
const queueHistory = atom(emptyQueueHistory())
const findUsages = atom(false)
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
    const checkProfile = profileNeedsSnapshot
    profileNeedsSnapshot = false
    if (checkProfile || initial && (view !== 'overview' && view !== 'queues' || view === 'queues' && read(selectedQueue))) {
      const overview = await plugin.request('rmq.snapshot')
      if (context?.signal.aborted || generation !== current) return
      showSnapshot(overview)
      if (generation !== current) return
    }
    if (view === 'topology' || view === 'admin') {
      await (view === 'topology' ? loadTopology() : loadAdmin())
      if (!context?.signal.aborted && generation === current) { set(updated,Date.now()); set(issue,'') }
      return
    }
    if (view === 'cluster') {
      const cluster = await plugin.request('rmq.cluster')
      if (!context?.signal.aborted && generation === current) {
        set(clusterData, cluster); set(updated, Date.now()); set(issue, '')
      }
      return
    }
    const q = view === 'queues' && read(selectedQueue)
    const x = view === 'exchanges' && read(selectedExchange)
    const result = q ? await plugin.request('rmq.queue',q) :
      x ? await plugin.request('rmq.exchange',x) :
      listKinds.includes(view) ? await plugin.request('rmq.list',{kind:view as ListKind}) :
      await plugin.request(initial ? 'rmq.snapshot' : 'rmq.refresh')
    if (context?.signal.aborted || generation !== current) return
    if (q) {
      const wasOpen = read(queueData)
      set(queueData,result as QueueDetail)
      if (!wasOpen && isDeadLetter(q.vhost, q.name)) {
        const s = read(snapshot)
        if (s.broker === 'sqs' && s.capabilities?.moveTasks !== false) watchSqsMoveTasks(q.name)
        else if (s.broker !== 'sqs' && !read(readOnly)) await Promise.all([loadDeathSummary(q.vhost,q.name),loadRedriveTargets(q.vhost,q.name)])
      }
    }
    else if (x) set(exchangeData,result as ExchangeDetail)
    else if (listKinds.includes(view)) {
      set(listData,result as ListResult)
      if (view === 'exchanges' && topologyNeedsRefresh()) {
        // Binding metadata is optional when the user's broker denies topology reads.
        try { await loadTopology(() => !context?.signal.aborted && generation === current) } catch { /* retain usable list */ }
      }
    }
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
function isDeadLetter(vhost:string, name:string) {
  const s = read(snapshot)
  const row = s.queues.find(q => q.vhost === vhost && q.name === name)
  if (s.broker === 'sqs') {
    const detail = read(queueData)
    const metadata = detail?.vhost === vhost && detail.name === name ? detail.sqs : undefined
    return !!(metadata?.sourceQueues ?? row?.sqs?.sourceQueues)?.length
  }
  return row?.isDlq === true
}
function refreshDeadLetter() {
  const q = read(selectedQueue)
  if (q && !read(readOnly) && read(snapshot).broker !== 'sqs') void loadDeathSummary(q.vhost,q.name)
  reload()
}
function navigate(action:()=>void) {
  generation++
  disarm()
  resetPeekGuard()
  stopSqsMoveTasks()
  set(dlqExtra,'')
  action()
  set(issue,'')
  void refresh()
}
function changeTab(v: string) {
  if (!viewAvailable(read(snapshot), v)) v = 'overview'
  navigate(()=>{set(sheet,null);set(tab,v);set(clusterData,null);resetResourceFilters();set(listData,null);set(selectedQueue,null);set(selectedExchange,null);set(selectedConnection,null);set(listSort,defaultListSort(v))})
}
function handleNavigation(value: unknown) {
  if (!value || typeof value !== 'object') return
  const event = value as { tab?: unknown; queue?: { vhost?: unknown; name?: unknown }; exchange?: { vhost?: unknown; name?: unknown } }
  if (typeof event.tab !== 'string' || !VIEWS.some(v => v === event.tab)) return
  const target = event.tab === 'queues' ? event.queue : event.tab === 'exchanges' ? event.exchange : undefined
  if (target && typeof target.vhost === 'string' && typeof target.name === 'string') {
    openTarget({ kind: event.tab === 'queues' ? 'queue' : 'exchange', vhost: target.vhost, name: target.name })
  } else changeTab(event.tab)
}
/** Opens a queue or exchange detail from another tab (Topology). */
function openTarget(t: Target) {
  if (t.kind === 'exchange' && !viewAvailable(read(snapshot), 'exchanges')) return changeTab('overview')
  navigate(()=>{
    set(sheet,null);resetResourceFilters();set(listData,null);set(selectedConnection,null);set(listSort,defaultListSort(t.kind === 'exchange' ? 'exchanges' : 'queues'))
    if (t.kind==='queue') {set(tab,'queues');set(selectedExchange,null);set(selectedQueue,{vhost:t.vhost,name:t.name});set(queueData,null)}
    else {set(tab,'exchanges');set(selectedQueue,null);set(selectedExchange,{vhost:t.vhost,name:t.name});set(exchangeData,null)}
  })
}
/** Reloads the current view after a management action, discarding any refresh already in flight. */
function reload() {
  generation++
  void refresh()
}
function topologyChanged() {
  resetTopologyData(); resetExchangeHistory(); reload()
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
  if (!viewAvailable(value, read(tab))) changeTab('overview')
  set(queueHistory, appendQueueHistory(read(queueHistory), value))
  const p = value.profile
  const key = p ? JSON.stringify([p.id, p.readOnly, p.url, p.username]) : ''
  if (!p || key === shownProfile) return
  if (shownProfile) { clearQueueShapes(); resetExchangeHistory(); resetTopologyData() }
  shownProfile = key
  setWatchlistProfile(p.id)
  void connection().catch(e => set(issue, String(e)))
}
/** After switching profile: views of the old broker's objects no longer apply. */
function profileChanged() {
  profileNeedsSnapshot = true
  resetExchangeHistory(); resetTopologyData()
  clearQueueShapes()
  navigate(()=>{set(clusterData,null);set(listData,null);set(selectedQueue,null);set(selectedExchange,null);set(selectedConnection,null);set(queueData,null);set(exchangeData,null)})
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
  set(listSort,defaultListSort(read(tab)))
  pending = false
  profileNeedsSnapshot = false
  previousVisible = read(ctx.visible)
  ctx.subscriptions.push(plugin.on('rmq.updated', value => {
    if (read(interval) !== '0' && read(ctx.visible)) {
      showSnapshot(value)
      if (value.status === 'ok' && read(tab)==='overview') set(issue,'')
      if (read(tab) === 'overview' || (read(tab) === 'queues' && !read(selectedQueue))) set(updated,value.fetchedAt)
    }
  }))
  ctx.subscriptions.push(plugin.on('rmq.navigate', handleNavigation))
  ctx.subscriptions.push(settings.onDidChange(() => { void connection().catch(e => set(issue, String(e))) }))
  ctx.subscriptions.push(setupReplay())
  ctx.subscriptions.push(setupMfa())
  ctx.subscriptions.push(setupWatchlist())
  ctx.subscriptions.push(setupProfiles())
  if (applyCheckSeed()?.expandTopology) expandTopologyOnLoad()
  shownProfile = ''
  void connection().catch(e => set(issue, String(e)))
  // A live worker can briefly be restarting during panel setup; retry on the next tick.
  set(ideCapabilities,[])
  set(findUsages,false)
  void Promise.resolve().then(()=>plugin.request('ide.capabilities')).then(r=>{
    if (!ctx.signal.aborted) set(findUsages, Array.isArray(r?.capabilities) && r.capabilities.includes('findUsages'))
    if (!ctx.signal.aborted) set(ideCapabilities, Array.isArray(r?.capabilities) ? r.capabilities : [])
  }).catch(()=>{})
  void refresh(true)
  const timer = setInterval(() => {
    tickPurgeClock()
    const visible = read(ctx.visible)
    const seconds = Number(read(interval))
    if (visible && seconds > 0 && (!previousVisible || Date.now() - lastTick >= seconds*1000)) void refresh()
    previousVisible = visible
  }, 250)
  return () => { clearInterval(timer); resetPeekGuard(); stopSqsMoveTasks(); disposeActions() }
}

export default function Panel() {
  const s = read(snapshot)
  const list = read(listData)
  const kind = read(tab)
  const openExchange = (key:string) => {
    if (list?.kind !== 'exchanges') return
    const x = list.rows.find(r=>JSON.stringify([r.vhost,r.name])===key)
    if (x) navigate(()=>{set(selectedExchange,{vhost:x.vhost,name:x.name});set(exchangeData,null)})
  }
  const detail = read(queueData)
  const detailRow = detail && s.queues.find(q=>q.vhost===detail.vhost && q.name===detail.name)
  const sqs = s.broker === 'sqs'
  const queueSettings = sqs && detail ? detail.sqs ?? detailRow?.sqs : undefined
  const detailProps = {
    sqs, queueSettings, delayed: detailRow?.delayed, capabilities: s.capabilities,
    onOpenQueue: (name: string) => { if (detail) openTarget({ kind: 'queue', vhost: detail.vhost, name }) }
  }
  const ro = read(readOnly)
  const pickable = kind==='exchanges' || kind==='connections' && !ro
  const connectionRows = list?.kind === 'connections' ? list.rows : []
  const pickedConnection = kind==='connections' && !ro ? connectionRows.find(r=>JSON.stringify([r.vhost,r.name])===read(selectedConnection)) : undefined
  const onListSelection = (key: string | undefined) => {
    if (kind==='connections') { disarm(); set(selectedConnection,key ?? null) }
    else if (key) openExchange(key)
  }
  const listTable = <ResourceList kind={kind} list={list} busy={read(busy)} sort={read(listSort)} onSort={v=>set(listSort,v)} onPick={pickable?onListSelection:undefined} selected={read(selectedConnection)} selectedContent={pickedConnection?<CloseConnection name={pickedConnection.name} label={pickedConnection.client || pickedConnection.name} onDone={()=>{set(selectedConnection,null);reload()}}/>:undefined} footer={kind==='exchanges'&&!ro?<AddExchange onDone={topologyChanged}/>:undefined}/>
  const overflowTabs = {
    connections: viewAvailable(s, 'connections') && <Tab value="connections" label="Connections">{kind==='connections'?listTable:null}</Tab>,
    channels: viewAvailable(s, 'channels') && <Tab value="channels" label="Channels">{kind==='channels'?listTable:null}</Tab>,
    cluster: viewAvailable(s, 'cluster') && <Tab value="cluster" label="Cluster">{kind==='cluster'?<ClusterView data={read(clusterData)} failed={!!read(issue)}/>:null}</Tab>,
    admin: viewAvailable(s, 'admin') && <Tab value="admin" label="Admin">{kind==='admin'?<AdminView profileReadOnly={!!s.profile && s.profile.kind !== "default"}/>:null}</Tab>
  }
  return <Stack gap="md">
    <ShellHeader snapshot={s} interval={read(interval)} onInterval={v=>{set(interval,v);if(v!=='0') void refresh()}} busy={read(busy)} refresh={()=>refresh()} onProfileChanged={profileChanged} url={read(url)} onProfiles={()=>set(sheet,'profiles')} onConnection={()=>set(sheet,'connection')}/>
    {s.status === 'error' ? <Callout tone="danger" title="Connection failed"><Text>{s.error}</Text><Text muted>Check URL/user in Settings → Plugins → Queue Visualizer, or set the password in the header menu.</Text></Callout> : null}
    {read(issue) ? <Callout tone="danger">{read(issue)}</Callout> : null}
    {!read(sheet) ? <ShellTabs label="Queue Visualizer views" value={kind} onChange={changeTab} overflowTabs={overflowTabs}>
    <Tab value="overview" label="Overview">
    {kind === 'overview' ? <Overview snapshot={s} queueHistory={read(queueHistory).queues} onOpen={(vhost,name)=>openTarget({kind:'queue',vhost,name})}/> : null}
    </Tab>
    {viewAvailable(s, 'flow') && <Tab value="flow" label="Flow">{kind==='flow'?<FlowView onOpen={openTarget}/>:null}</Tab>}
    <Tab value="queues" label="Queues">{kind==='queues' ? read(selectedQueue) ? <KitBox className="d-detail-screen" gap="none">
      <KitBox className="d-detail-crumb" direction="row" align="center" gap="xs"><Button variant="ghost" onPress={()=>navigate(()=>{set(selectedQueue,null);set(queueData,null);set(dlqExtra,'')})}>Queues</Button><Text muted>/</Text><Text weight="medium" truncate>{read(selectedQueue)?.name}</Text>{detail && <><KitBox grow/>{isDeadLetter(detail.vhost,detail.name) ? <DeathBadges consumers={detail.consumers} unknownConsumers={sqs} actions={<MenuButton icon="more" id="dlq-extras" accessibleLabel="DLQ actions" items={[
          ...(!ro?[...(sqs ? [] : [{label:'Move to…',onPress:()=>set(dlqExtra,read(dlqExtra)==='move'?'':'move')},{label:'Source queues',onPress:()=>set(dlqExtra,read(dlqExtra)==='sources'?'':'sources')}]),...([{label:'Publish',mode:'publish'},{label:'Get messages',mode:'peek'},{label:'Purge…',mode:'purge',tone:'danger' as const},{label:'Delete queue',mode:'delete',tone:'danger' as const}].map(a=>({label:a.label,tone:a.tone,onPress:()=>{disarm();resetPeekGuard();set(dlqExtra,read(dlqExtra)===a.mode?'':a.mode)}})))]:[]),...(sqs ? [] : [{label:'Queue details',onPress:()=>set(dlqExtra,read(dlqExtra)==='details'?'':'details')}])
        ]}/>}/> : <QueueBadges detail={detail} queueSettings={queueSettings} delayed={detailRow?.delayed} threshold={detailRow ? queueThreshold(s,detailRow) : null}/>}</>}</KitBox>
      {detail ? isDeadLetter(detail.vhost,detail.name) ? <KitBox className="d-dlq-detail" gap="none">
        <DeathHeader vhost={detail.vhost} queue={detail.name} messages={detail.messages} readOnly={ro || sqs}/>
        {sqs && s.capabilities?.moveTasks !== false && <SqsRedrive vhost={detail.vhost} queue={detail.name} queues={s.queues.filter(q=>q.vhost===detail.vhost).map(q=>q.name)} readOnly={ro} onDone={refreshDeadLetter}/>}
        {!ro && !sqs && <Redrive vhost={detail.vhost} queue={detail.name} messages={detail.messages} onDone={refreshDeadLetter}/>}
        {!ro && !sqs && read(dlqExtra)==='move' && <MoveMessages vhost={detail.vhost} queue={detail.name} queues={read(snapshot).queues.filter(q=>q.vhost===detail.vhost).map(q=>q.name)} onDone={refreshDeadLetter}/>}
        {!ro && ['publish','peek','purge','delete'].includes(read(dlqExtra)) && <QueueActions dlq sqs={sqs} sqsProfile={s.profile?.id} modeOverride={read(dlqExtra)} stream={s.capabilities?.stream !== false && detail.type==='stream'} hideRedrive vhost={detail.vhost} queue={detail.name} messages={detail.messages} onChanged={refreshDeadLetter} onDeleted={()=>navigate(()=>{set(selectedQueue,null);set(queueData,null)})}/>}
        {(sqs || read(dlqExtra)==='details') && <QueueDetails {...detailProps} badgesInCrumb={sqs} onTopologyChanged={topologyChanged} findUsages={read(findUsages)} detail={detail}/>}
        {sqs ? <SqsDeathReasons messages={fetchedMessages(detail.vhost, detail.name)} readOnly={ro}/> : !ro && s.capabilities?.xDeath !== false && <DeathReasons vhost={detail.vhost} queue={detail.name} showSources={read(dlqExtra)==='sources'}/>}
      </KitBox> : <QueueDetails {...detailProps} badgesInCrumb onTopologyChanged={topologyChanged} findUsages={read(findUsages)} detail={detail} samples={read(queueHistory).queues[`${detail.vhost}|${detail.name}`]} threshold={detailRow ? queueThreshold(s,detailRow) : null}
        messageSection={ro||s.capabilities?.stream !== false && detail.type==='stream'?undefined:<GetMessages sqs={sqs} vhost={detail.vhost} queue={detail.name} ready={detail.ready}/>}
        children={ro?undefined:items=><QueueActions sqs={sqs} sqsProfile={s.profile?.id} hideRedrive={sqs} stream={s.capabilities?.stream !== false && detail.type === 'stream'} vhost={detail.vhost} queue={detail.name} messages={detail.messages} onChanged={reload} onDeleted={()=>navigate(()=>{set(selectedQueue,null);set(queueData,null)})} extraItems={items}/>}/> :read(issue)?null:<Skeleton shape="block" label="Loading queue"/>}
      </KitBox>:<Stack gap="md">
      <QueuesList snapshot={s} history={read(queueHistory).queues} onOpen={(vhost,name)=>openTarget({kind:'queue',vhost,name})} footer={ro?undefined:<AddQueue onDone={reload}/>}/>
    </Stack>:null}</Tab>
    {viewAvailable(s, 'exchanges') && <Tab value="exchanges" label="Exchanges">{kind==='exchanges' ? read(selectedExchange) ? <KitBox className="d-detail-screen" gap="none"><KitBox className="d-detail-crumb" direction="row" align="center" gap="xs"><Button variant="ghost" onPress={()=>navigate(()=>{set(selectedExchange,null);set(exchangeData,null)})}>Exchanges</Button><Text muted>/</Text><Text weight="medium" truncate>{read(selectedExchange)?.name || "(AMQP default)"}</Text>{read(exchangeData) && <><KitBox grow/><ExchangeBadges detail={read(exchangeData)!} findUsages={read(findUsages)}/></>}</KitBox>{read(exchangeData)?<Stack gap="md"><ExchangeDetails detail={read(exchangeData)!} onTopologyChanged={topologyChanged} onDeleted={()=>{resetTopologyData();resetExchangeHistory();navigate(()=>{set(selectedExchange,null);set(exchangeData,null);set(listData,null)})}}/>{ro?null:read(exchangeData)!.internal?<Text muted size="xs">Internal exchanges do not accept published messages.</Text>:<PublishForm vhost={read(exchangeData)!.vhost} exchange={read(exchangeData)!.name} onDone={reload}/>}</Stack>:read(issue)?null:<Skeleton shape="block" label="Loading exchange"/>}</KitBox>:<Stack gap="md">{listTable}</Stack>:null}</Tab>}
    {viewAvailable(s, 'topology') && <Tab value="topology" label="Topology">{kind==='topology'?<TopologyView snapshot={s} onOpen={openTarget} failed={!!read(issue)}/>:null}</Tab>}
    </ShellTabs> : <KitBox className="d-shell-extra" gap="sm">
    <Button variant="ghost" onPress={()=>set(sheet,null)}>← Back to panel</Button>
    {read(sheet)==='profiles' ? <ProfilesSection snapshot={s} onChanged={profileChanged}/> :
    <KitBox className="f1-form f1-panel" gap="md"><Text weight="semibold">Connection</Text>
      <KeyValue items={[{label:'Profile',value:s.profile?.name ?? 'Default'},{label:'URL',value:read(url)},{label:'Username',value:read(username)}]}/>
      <Input label="Password" type="password" value={read(password)} onChange={v => set(password,v)}/>
      <Row wrap><KitButton variant="primary" onPress={() => changePassword(false)}>Save password</KitButton><Button variant="outline" onPress={() => changePassword(true)}>Clear</Button></Row>
    </KitBox>}
    </KitBox>}
    <MfaPrompt/>
    <ShellFooter interval={read(interval)} pinned={s.profile?.pinned === true} url={s.broker === 'sqs' ? undefined : read(url)} updated={read(updated)}/>
  </Stack>
}
