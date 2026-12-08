// Management controls: publish, get messages, purge/delete, add queue, close connection.
// Every draft lives in a keyed memory atom, so auto refresh and hot reload never reset what was typed.
import { atom, read, set, update, plugin, Stack, Row, Box, Heading, Text, Button, IconButton, Input, Textarea, Switch, Select, Checkbox, Collapsible, Separator } from 'orca'
import {
  parseKeyValues, checkPublish, wholeNumberIn, publishSummary,
  MAX_PAYLOAD_BYTES, MAX_PEEK, type PayloadEncoding, type PeekResult, type PublishRequest
} from '../actions'
import { queueKey, exchangeKey, MAX_SEARCH_FETCH, type PublishFields } from '../message-tools'
import { disarm, run, StatusLine, Problems, TwoStep, isBusy, setStatus } from './common'
import { Templates, RecentPublishes, rememberPublish } from './templates'
import { MessageResults } from './message-search'
import { resetMessageCompare } from './message-open'
import { KitBox, KitCollapsible, SectionHeader, MenuButton, Button as KitButton } from './kit'
import { observe, driftOf, type ShapeStore } from '../schema-model'
import { PublishFromFile } from './replay'
import { Redrive, loadRedriveTargets } from './redrive'
export { disarm, disposeActions } from './common'

type Draft = { persistent: boolean; headers: string; properties: string; payload: string; encoding: PayloadEncoding; repeat: string; routingKey: string }
type PeekForm = { mode: 'requeue' | 'remove'; count: string; search: boolean }
type QueueDraft = { vhost: string; name: string; durable: boolean; autoDelete: boolean; args: string }

const blankDraft: Draft = { persistent: false, headers: '', properties: '', payload: '', encoding: 'string', repeat: '1', routingKey: '' }
const blankPeek: PeekForm = { mode: 'requeue', count: '1', search: false }
const blankQueue: QueueDraft = { vhost: '/', name: '', durable: true, autoDelete: false, args: '' }

/** Mirrors the readOnly setting; panel.tsx keeps it current. */
export const readOnly = atom('readOnly', false)
const drafts = atom<Record<string, Draft>>('publishDrafts', {})
const peekForms = atom<Record<string, PeekForm>>('peekForms', {})
const shapes = atom<ShapeStore>({})
export const queueShapeDrift = (vhost: string, queue: string) => driftOf(read(shapes), queueTarget(vhost, queue))
export const clearQueueShapes = () => set(shapes, {})
const peekModes=atom<Record<string,boolean>>({})
const peekResults = atom<Record<string, PeekResult>>('peekResults', {})
const deleteOptions = atom<Record<string, { ifEmpty: boolean; ifUnused: boolean }>>('deleteOptions', {})
const searchExpanded=atom<Record<string,boolean>>({})
const selectedAction = atom<Record<string, string>>({})
const queueDraft = atom<QueueDraft>('addQueueDraft', blankQueue)

/**
 * Check scenarios only: a replayed still frame cannot press Get or type a payload,
 * so a scenario may seed these in-memory drafts and results here. Nothing in the plugin writes it.
 */
export type CheckSeed = { publishDrafts?: Record<string, Partial<Draft>>; peekResults?: Record<string, PeekResult>; expandTopology?: boolean }
const checkSeed = atom<CheckSeed | null>('checkSeed', null, { persist: 'plugin' })
export function applyCheckSeed(): CheckSeed | null {
  const seed = read(checkSeed)
  if (!seed) return null
  if (seed.publishDrafts) set(drafts, Object.fromEntries(Object.entries(seed.publishDrafts).map(([k, d]) => [k, { ...blankDraft, ...d }])))
  if (seed.peekResults) set(peekResults, seed.peekResults)
  return seed
}

export const queueTarget = (vhost: string, name: string) => JSON.stringify(['q', vhost, name])
export const exchangeTarget = (vhost: string, name: string) => JSON.stringify(['x', vhost, name])

// ---------------------------------------------------------------------------
// Publish

type PublishProps = { vhost: string; exchange: string; queue?: string; onDone: () => void }

/** The publish request for a set of form fields, or the reasons it cannot be sent. */
function publishRequest(vhost: string, exchange: string, routingKey: string, f: PublishFields, repeatText: string): { request: PublishRequest | null; check: ReturnType<typeof checkPublish> } {
  const check = checkPublish({ ...f, repeat: repeatText }, exchange, routingKey)
  if (check.blockers.length || check.repeat === null) return { request: null, check }
  return {
    check,
    request: {
      vhost, exchange, routingKey, payload: f.payload, payloadEncoding: f.encoding, persistent: f.persistent, repeat: check.repeat,
      ...(check.contentType ? { contentType: check.contentType } : {}),
      ...(Object.keys(check.headers).length ? { headers: check.headers } : {}),
      ...(Object.keys(check.properties).length ? { properties: check.properties } : {})
    }
  }
}

/** The console's "Publish message". With `queue` it goes through the default exchange to that queue. */
export function PublishForm({ vhost, exchange, queue, onDone }: PublishProps) {
  const target = queue !== undefined ? queueTarget(vhost, queue) : exchangeTarget(vhost, exchange)
  const storeKey = queue !== undefined ? queueKey(vhost, queue) : exchangeKey(vhost, exchange)
  const d = { ...blankDraft, ...read(drafts)[target] }
  const edit = (patch: Partial<Draft>) => update(drafts, all => ({ ...all, [target]: { ...blankDraft, ...all[target], ...patch } }))
  const id = 'publish:' + target
  const routingKey = queue ?? d.routingKey
  const fields: PublishFields = { persistent: d.persistent, headers: d.headers, properties: d.properties, payload: d.payload, encoding: d.encoding, routingKey: d.routingKey }
  const { request, check } = publishRequest(vhost, exchange, routingKey, fields, d.repeat)
  const { blockers, warnings, repeat } = check
  const busy = isBusy(id)
  const sendFields = (f: PublishFields, req: PublishRequest | null) => {
    if (!req) return
    return run(id, () => plugin.request('rmq.publish', req), result => {
      rememberPublish(storeKey, { ...f, routingKey: req.routingKey }, req.repeat ?? 1)
      const s = publishSummary(result)
      return { tone: s.tone, text: s.text }
    }).then(changed => { if (changed) onDone() })
  }
  const load = (f: PublishFields) => edit({
    persistent: f.persistent, headers: f.headers, properties: f.properties, payload: f.payload, encoding: f.encoding,
    ...(queue === undefined ? { routingKey: f.routingKey } : {})
  })
  const resend = (f: PublishFields & { repeat: number }) => {
    const again = publishRequest(vhost, exchange, queue ?? f.routingKey, f, String(f.repeat))
    if (!again.request) {
      setBlocked(id, again.check.blockers)
      return
    }
    return sendFields(f, again.request)
  }
  return <KitCollapsible titleIcon={queue === undefined ? "upload" : undefined} title="Publish message" description={queue === undefined ? "Routing key, headers, payload" : undefined} defaultOpen={queue !== undefined}>
    <KitBox className="f1-form f1-publish-form" gap="md">
      <Templates target={storeKey} fields={fields} onLoad={load}/>
      <Separator/>
      {queue !== undefined
        ? <Text muted size="xs">Sent through the default exchange with routing key "{queue}".</Text>
        : <Input label="Routing key" value={d.routingKey} placeholder={exchange ? 'Optional for fanout exchanges' : 'Queue name'} onChange={v => edit({ routingKey: v })}/>}
      <Switch label="Delivery mode: persistent" checked={d.persistent} onChange={v => edit({ persistent: v })}/>
      <Textarea label="Headers" rows={3} placeholder={'key=value per line\nretry=3'} value={d.headers} invalid={check.headersInvalid} onChange={v => edit({ headers: v })}/>
      <Textarea label="Properties" rows={3} placeholder={'content_type=application/json\ncorrelation_id=…'} value={d.properties} invalid={check.propertiesInvalid} onChange={v => edit({ properties: v })}/>
      <Text muted size="xs">Properties: content_type, correlation_id, message_id, reply_to, expiration, priority, type, app_id.</Text>
      <Textarea label="Payload" rows={8} value={d.payload} invalid={check.bytes > MAX_PAYLOAD_BYTES} onChange={v => edit({ payload: v })}/>
      <KitBox className="f1-form-pair" direction="row" gap="md">
        <Select label="Payload encoding" value={d.encoding} options={[{ value: 'string', label: 'String' }, { value: 'base64', label: 'Base64' }]} onChange={v => edit({ encoding: v === 'base64' ? 'base64' : 'string' })}/>
        <Input label="Repeat" value={d.repeat} maxLength={3} invalid={repeat === null} onChange={v => edit({ repeat: v })}/>
      </KitBox>
      <Problems items={blockers}/>
      <Problems items={warnings} tone="warning"/>
      <Row gap="sm"><KitButton variant="primary" icon="upload" disabled={busy || blockers.length > 0} onPress={() => sendFields(fields, request)}>Publish message</KitButton>{busy ? <Text muted size="xs">Publishing…</Text> : null}</Row>
      <StatusLine id={id}/>
      <PublishFromFile vhost={vhost} exchange={exchange} queue={queue} onDone={onDone}/>
      <RecentPublishes target={storeKey} onLoad={load} onResend={read(readOnly) ? undefined : resend} busy={busy}/>
    </KitBox>
  </KitCollapsible>
}

function setBlocked(id: string, blockers: string[]) {
  setStatus(id, { tone: 'danger', text: `Cannot resend: ${blockers.join(' ')}` })
}

// ---------------------------------------------------------------------------
// Get messages

function messageControls(vhost:string,queue:string) {
  const target = queueTarget(vhost, queue)
  const f = { ...blankPeek, ...read(peekForms)[target] }
  const edit = (patch: Partial<PeekForm>) => update(peekForms, all => ({ ...all, [target]: { ...blankPeek, ...all[target], ...patch } }))
  const id = 'peek:' + target
  const remove = f.mode === 'remove'
  const search = f.search && !remove
  const max = search ? MAX_SEARCH_FETCH : MAX_PEEK
  const count = wholeNumberIn(f.count, 1, max)
  const result = read(peekResults)[target]
  const busy = isBusy(id)
  const get = () => {
    if (count === null) return
    const request = search
      ? plugin.request('rmq.searchFetch', { vhost, queue, count }, { timeoutMs: 120_000 })
      : plugin.request('rmq.peek', { vhost, queue, count, requeue: !remove })
    return run(id, () => request, r => {
      resetMessageCompare(target)
      update(peekResults, all => ({ ...all, [target]: r }))
      update(peekModes,all=>({...all,[target]:remove}))
      if (!remove) update(shapes, store => {
        for (const message of r.messages) {
          if (message.encoding !== 'string' || message.payloadTruncated) continue
          try { JSON.parse(message.payload) } catch { continue }
          store = observe(store, target, message.payload, Date.now())
        }
        return store
      })
      return r.messages.length ? {} : { tone: 'warning', text: 'Queue is empty.' }
    })
  }
  return {target,f,edit,id,remove,search,max,count,result,busy,get}
}
export function GetMessages({vhost,queue,ready}: {vhost:string;queue:string;ready?:number}) {
  const {target,f,edit,id,remove,search,max,count,result,busy,get}=messageControls(vhost,queue)
  const advanced = !!read(searchExpanded)[target]
  return <KitBox className="d-message-section" gap="sm">
    {ready===undefined && <SectionHeader title="Get messages" aside={result ? `${result.messages.length} of ${ready ?? result.remaining} · ${read(peekModes)[target]?'acked':'requeued'}` : undefined}/>}
    <KitBox className="d-message-tools" direction="row" align="center" gap="xs" wrap>
      <Text muted size="xs">Count</Text><KitBox className="d-count-field f1-count-stepper" direction="row" align="center" gap="none"><Input label="Messages" labelHidden value={f.count} maxLength={3} invalid={count === null} onChange={v => edit({count:v})} onSubmit={()=>{void get()}}/><KitBox className="f1-count-arrows" gap="none"><IconButton icon="collapse" label="Increase message count" size="xs" disabled={count===max} onPress={()=>edit({count:String(Math.min(max,(count??0)+1))})}/><IconButton icon="expand" label="Decrease message count" size="xs" disabled={count===1} onPress={()=>edit({count:String(Math.max(1,(count??2)-1))})}/></KitBox></KitBox>
      <KitBox className="d-peek-segment" direction="row" gap="none"><KitButton variant={!remove?'primary':'secondary'} onPress={()=>edit({mode:'requeue'})}>Peek</KitButton><KitButton variant={remove?'primary':'secondary'} onPress={()=>edit({mode:'remove'})}>Ack</KitButton></KitBox>
      <Button variant="ghost" size="sm" disabled={!result?.messages.length} onPress={()=>run('copy:'+target,async()=>{await navigator.clipboard.writeText(JSON.stringify(result?.messages ?? [],null,2));return true},()=>({tone:'success',text:'Copied messages.'}))}>Copy all</Button>
    </KitBox>
    {ready!==undefined && result && <Text muted size="xs">{result.messages.length} of {ready} · {read(peekModes)[target]?'acked':'requeued'}</Text>}
    {remove && <Text tone="danger" size="xs">Destructive: messages you get are removed from the queue.</Text>}
    <KitBox className="f1-message-search" gap="sm">
      {advanced && <Checkbox label={`Fetch for search (up to ${MAX_SEARCH_FETCH})`} description="Requeue mode only" checked={search} disabled={remove} onChange={v=>edit({search:v})}/>}
      {search && <Text muted size="xs">Requeue sets the redelivered flag on every fetched message and may reorder the queue.</Text>}
      {count===null && <Text tone="danger" size="xs">Messages must be a whole number 1–{max}.</Text>}
      <KitBox className="d-fetch-button" direction="row" gap="xs">{(advanced||ready===undefined)&&<Button size="sm" variant="ghost" tone={remove?'danger':undefined} disabled={busy||count===null} onPress={get}>Get message(s)</Button>}{(advanced||ready===undefined)&&<Button size="sm" variant="ghost" onPress={()=>update(searchExpanded,all=>({...all,[target]:!advanced}))}>{advanced?'Hide search':'Search / export'}</Button>}</KitBox>
      <StatusLine id={id}/><StatusLine id={'copy:'+target}/>
      {advanced&&result&&<Text muted size="xs">Queue messages remaining: {result.remaining}</Text>}
    </KitBox>
    {result?.messages.length ? <MessageResults target={target} vhost={vhost} queue={queue} result={result} advanced={advanced}/> : null}
  </KitBox>
}

// ---------------------------------------------------------------------------
// Two-step confirmation, purge and delete

export function DangerZone({ vhost, queue, messages, onPurged, onDeleted, mode }: { vhost: string; queue: string; messages: number; onPurged: () => void; onDeleted: () => void; mode?: 'purge'|'delete' }) {
  const target = queueTarget(vhost, queue)
  const saved = read(deleteOptions)[target]
  const opts = { ifEmpty: saved?.ifEmpty === true, ifUnused: saved?.ifUnused === true }
  const setOpt = (patch: Partial<typeof opts>) => update(deleteOptions, all => ({ ...all, [target]: { ...opts, ...patch } }))
  const purgeId = 'purge:' + target, deleteId = 'delete:' + target
  const purge = () => run(purgeId, () => plugin.request('rmq.purge', { vhost, queue }), () => ({ tone: 'success', text: 'Queue purged.' }))
    .then(changed => { if (changed) onPurged() })
  const remove = () => run(deleteId, () => plugin.request('rmq.deleteQueue', { vhost, queue, ...opts }), () => ({ tone: 'success', text: 'Queue deleted.' }))
    .then(changed => { if (changed) onDeleted() })
  return <Collapsible title="Danger zone" description="Purge or delete this queue" defaultOpen={!!mode}>
    <Box border="danger" radius="sm" padding="sm" gap="sm">
      {mode !== 'delete' && <Stack gap="sm"><Text size="xs" muted>Purge removes every ready message from the queue.</Text>
      <TwoStep id={purgeId} label="Purge messages" confirm={`Confirm purge of ${messages} message${messages === 1 ? '' : 's'}`} icon="delete" onConfirm={purge} busy={isBusy(purgeId)}/>
      <StatusLine id={purgeId}/></Stack>}
      {mode !== 'purge' && <KitBox className="f1-form" gap="md">
      <Checkbox label="If empty" description="Refuse when the queue has messages" checked={opts.ifEmpty} onChange={v => setOpt({ ifEmpty: v })}/>
      <Checkbox label="If unused" description="Refuse when the queue has consumers" checked={opts.ifUnused} onChange={v => setOpt({ ifUnused: v })}/>
      <TwoStep id={deleteId} label="Delete queue" confirm={`Confirm delete ${queue}`} icon="delete" onConfirm={remove} busy={isBusy(deleteId)}/>
      <StatusLine id={deleteId}/></KitBox>}
    </Box>
  </Collapsible>
}

/** Everything below a queue's details. */
export function QueueActions({ vhost, queue, messages, onChanged, onDeleted, hideRedrive, stream, dlq, modeOverride, extraItems=[], extraContent }: { stream?: boolean; hideRedrive?: boolean; dlq?:boolean; modeOverride?:string; vhost: string; queue: string; messages: number; onChanged: () => void; onDeleted: () => void; extraItems?:{label:string;onPress:()=>unknown}[]; extraContent?:import('orca').OrcaNode }) {
  const key = queueTarget(vhost, queue)
  const selected = modeOverride ?? read(selectedAction)[key]
  const controls = messageControls(vhost,queue)
  const choose = (mode: string) => { disarm(); if(mode==='redrive'&&selected!==mode)void loadRedriveTargets(vhost,queue); update(selectedAction, all=>({...all,[key]:selected===mode?'':mode})) }
  return <KitBox gap="sm">
    {!modeOverride&&<KitBox className="d-detail-actions" direction="row" align="center" gap="xs" wrap>
      {!dlq && <KitButton onPress={()=>choose('publish')}>Publish</KitButton>}
      {!dlq && !stream && <KitButton variant={controls.remove?'danger':'primary'} disabled={controls.busy||controls.count===null} onPress={()=>controls.get()}>Get messages</KitButton>}
      <KitBox grow/>
      {!dlq && <KitButton variant="danger" onPress={()=>choose('purge')}>Purge…</KitButton>}
      <MenuButton icon="more" id={'queue-actions:'+key} accessibleLabel="Queue actions" items={[
        ...(dlq?[{label:'Publish',onPress:()=>choose('publish')},{label:'Get messages',onPress:()=>choose('peek')},{label:'Purge…',onPress:()=>choose('purge'),tone:'danger' as const}]:[]),
        {label:'Search / export',onPress:()=>update(searchExpanded,all=>({...all,[key]:!all[key]}))},
        {label:'Delete queue',onPress:()=>choose('delete'),tone:'danger'},
        ...(!hideRedrive?[{label:'Redrive messages',onPress:()=>choose('redrive')}]:[]),...extraItems
      ]}/>
    </KitBox>}
    {selected === 'publish' && <PublishForm vhost={vhost} exchange="" queue={queue} onDone={onChanged}/>}
    {dlq && !stream && selected==='peek' && <GetMessages vhost={vhost} queue={queue}/>}
    {(selected === 'purge' || selected === 'delete') && <DangerZone vhost={vhost} queue={queue} messages={messages} onPurged={onChanged} onDeleted={onDeleted} mode={selected}/>}
    {selected==='redrive' && !hideRedrive && <Redrive vhost={vhost} queue={queue} onDone={onChanged} defaultOpen/>}
    {extraContent}
  </KitBox>
}

// ---------------------------------------------------------------------------
// Add queue, close connection

const addQueueOpen = atom(false)
export function AddQueue({ onDone }: { onDone: () => void }) {
  const d = read(queueDraft)
  const edit = (patch: Partial<QueueDraft>) => update(queueDraft, q => ({ ...q, ...patch }))
  const args = parseKeyValues(d.args)
  const id = 'declare'
  const busy = isBusy(id)
  const blocked = !d.name.trim() || args.errors.length > 0
  const add = () => {
    if (blocked) return
    const name = d.name.trim(), vhost = d.vhost.trim() || '/'
    return run(id, () => plugin.request('rmq.declareQueue', {
      vhost, name, durable: d.durable, autoDelete: d.autoDelete, ...(Object.keys(args.values).length ? { arguments: args.values } : {})
    }), () => ({ tone: 'success', text: `Queue "${name}" added.` })).then(changed => {
      if (!changed) return
      edit({ name: '' })
      onDone()
    })
  }
  if (!read(addQueueOpen)) return <Row><Button variant="ghost" icon="add" onPress={() => set(addQueueOpen, true)}>Add queue</Button></Row>
  return <KitBox className="f1-form f1-panel" width="100%" gap="md">
    <Row align="center"><Text weight="semibold">Add queue</Text><KitBox grow/><Button variant="ghost" onPress={() => set(addQueueOpen, false)}>Cancel</Button></Row>
    <Stack gap="md">
      <Input label="Virtual host" value={d.vhost} onChange={v => edit({ vhost: v })}/>
      <Input label="Name" value={d.name} onChange={v => edit({ name: v })} onSubmit={() => { void add() }}/>
      <Switch label="Durable" checked={d.durable} onChange={v => edit({ durable: v })}/>
      <Switch label="Auto delete" checked={d.autoDelete} onChange={v => edit({ autoDelete: v })}/>
      <Textarea label="Arguments" rows={3} placeholder={'key=value per line\nx-queue-type=quorum\nx-max-length=1000'} value={d.args} invalid={args.errors.length > 0} onChange={v => edit({ args: v })}/>
      <Problems items={args.errors}/>
      <KitButton variant="primary" icon="add" disabled={busy || blocked} onPress={add}>Add queue</KitButton>
      <StatusLine id={id}/>
    </Stack>
  </KitBox>
}

export function CloseConnection({ name, label, onDone }: { name: string; label: string; onDone: () => void }) {
  const id = 'close:' + name
  const close = () => run(id, () => plugin.request('rmq.closeConnection', { name }), () => ({ tone: 'success', text: 'Connection closed.' }))
    .then(changed => { if (changed) onDone() })
  return <Box border radius="sm" padding="sm" gap="sm">
    <Text size="xs" muted>Selected connection</Text>
    <Text weight="medium" truncate>{label}</Text>
    <TwoStep id={id} label="Close connection" confirm={`Confirm close ${label}`} icon="close" onConfirm={close} busy={isBusy(id)}/>
    <StatusLine id={id}/>
  </Box>
}
