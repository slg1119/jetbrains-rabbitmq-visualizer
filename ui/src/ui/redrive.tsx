// "Redrive messages": move messages from this queue (usually a DLQ) back to its source queue.
import { atom, read, update, plugin, Stack, Text, Input, Select, Switch, Collapsible, Button, Box } from 'orca'
import { parseRedriveCount, redriveSummary, MAX_REDRIVE, type RedriveTargets } from '../message-tools'
import type { DeathSummary } from '../dlq-summary'
import { Badge, KitBox, ListRow, SectionHeader, ChipGroup } from './kit'
import { run, StatusLine, TwoStep, isBusy, setStatus } from './common'

type Form = { target: string; count: string; strip: boolean }
const blankForm: Form = { target: '', count: 'all', strip: true }
const forms = atom<Record<string, Form>>('redriveForms', {})
const summaries = atom<Record<string, DeathSummary>>('dlqSummaries', {})
export function loadDeathSummary(vhost: string, queue: string) {
  const key = JSON.stringify([vhost, queue])
  update(summaries, all => { const next = {...all}; delete next[key]; return next })
  return run('dlqSummary:' + key, () => plugin.request('rmq.dlqSummary', { vhost, queue }), result => {
    update(summaries, all => ({ ...all, [key]: result }))
    return {}
  })
}

export function DeathHeader({vhost, queue, messages, consumers, readOnly}: {vhost:string; queue:string; messages:number; consumers:number; readOnly?:boolean}) {
  const summary = readOnly ? undefined : read(summaries)[JSON.stringify([vhost, queue])]
  const age = (time:number) => { const minutes=Math.max(0,Math.floor((Date.now()-time)/60000)); return minutes>=60 ? Math.floor(minutes/60)+" h" : minutes+" min" }
  return <KitBox gap="sm">
    <KitBox direction="row" align="center" gap="sm"><KitBox className="d-death-title"><Text weight="semibold">{queue}</Text></KitBox><Badge tone="danger">DLQ</Badge><KitBox grow/><Text muted size="xs">{consumers ? consumers + ' consumers' : 'No consumers'}</Text></KitBox>
    <KitBox direction="row" align="center" gap="sm"><KitBox className="d-death-count"><Text tone="danger" weight="semibold">{messages}</Text></KitBox><Text muted>dead letters{summary?.oldest != null ? ' · oldest ' + age(summary.oldest) : ''}{summary?.newest != null ? ' · newest ' + age(summary.newest) : ''}</Text></KitBox>
  </KitBox>
}
export function DeathReasons({vhost, queue}: {vhost:string; queue:string}) {
  const key = JSON.stringify([vhost, queue]), id = 'dlqSummary:' + key
  const summary = read(summaries)[key]
  const counts = new Map<string, number>()
  for (const source of summary?.sources ?? []) counts.set(source.queue, (counts.get(source.queue) ?? 0) + source.count)
  const sources = [...counts].sort((a,b) => b[1]-a[1])
  const bar = (count:number, max:number, tone:string) => <KitBox direction="row" align="center" gap="sm"><KitBox className={'d-death-bar d-chart-tone-' + tone}><KitBox className={'d-death-fill d-death-width-' + Math.max(1,Math.round(10 * count / Math.max(1,max)))}/></KitBox><KitBox className="d-death-number"><Text weight="medium">{count}</Text></KitBox></KitBox>
  return <Stack gap="sm">
    <SectionHeader title="Why they died" aside="from x-death"/>
    {isBusy(id) ? <Text muted>Loading reasons…</Text> : null}
    <StatusLine id={id}/>
    {summary && <Stack gap="none">
      {summary.reasons.length ? summary.reasons.map(r => <ListRow title={r.reason} meta={({rejected:"Rejected without requeue",expired:"Message TTL expired",maxlen:"Queue length limit reached",delivery_limit:"Delivery limit reached",other:"Other reason"})[r.reason]} trailing={bar(r.count,Math.max(...summary.reasons.map(x=>x.count)),r.reason==='rejected'?'danger':r.reason==='expired'?'warning':'neutral')}/>) : <Text muted>No x-death entries in sampled messages.</Text>}
      <SectionHeader title="Source queues"/>
      {sources.map(([name,count]) => <ListRow title={name} trailing={bar(count,sources[0][1],'neutral')}/>)}
    </Stack>}
    <Text muted size="xs">Counts reflect sampled x-death entries, not the entire queue.</Text>
  </Stack>
}

const moveForms = atom<Record<string, {destination:string; count:string}>>('moveMessageForms', {})
export function MoveMessages({vhost, queue, queues, onDone}: {vhost:string; queue:string; queues:string[]; onDone:()=>void}) {
  const key = JSON.stringify([vhost,queue]), id = 'moveMessages:' + key
  const f = read(moveForms)[key] ?? {destination:'',count:'10'}
  const edit = (patch:Partial<typeof f>) => update(moveForms, all=>({...all,[key]:{...f,...patch}}))
  const options = queues.filter(q=>q!==queue)
  const valid = options.includes(f.destination)
  const count = f.count === 'all' ? 'all' : Number(f.count)
  return <Collapsible title="Move to…" description="Move messages to another queue">
    <Stack gap="sm">
      <Select label="Destination queue" placeholder="Choose a queue" value={f.destination} options={options.map(name=>({value:name,label:name}))} onChange={destination=>edit({destination})}/>
      <ChipGroup options={[{label:'10',value:'10'},{label:'100',value:'100'},{label:'All',value:'all'}]} value={f.count} onChange={count=>edit({count})}/>
      <TwoStep id={id} label="Move to…" confirm={`Confirm move ${count} messages to ${f.destination}`} disabled={!valid} busy={isBusy(id)} onConfirm={()=>{if(valid) void run(id,()=>plugin.request('rmq.moveMessages',{vhost,source:queue,destination:f.destination,count},{timeoutMs:120_000}),r=>redriveSummary(r,f.destination)).then(changed=>{if(changed)onDone()})}}/>
      <StatusLine id={id}/>
    </Stack>
  </Collapsible>
}

const targets = atom<Record<string, RedriveTargets>>('redriveTargets', {})
export function loadRedriveTargets(vhost:string, queue:string) {
  const key = JSON.stringify([vhost,queue])
  return run('redriveTargets:' + key, () => plugin.request('rmq.redriveTargets', { vhost, queue }), r => {
    update(targets, all => ({ ...all, [key]: r }))
    return {}
  })
}

/** A Select draws at most 500 options; past that the target is typed. */
const MAX_SELECT = 400
const REASONS = { 'dead-letter-routing-key': 'its x-dead-letter-routing-key names this queue', name: 'matched by name' } as const

export function Redrive({ vhost, queue, onDone, defaultOpen }: { vhost: string; queue: string; onDone: () => void; defaultOpen?: boolean }) {
  const key = JSON.stringify([vhost, queue])
  const f = { ...blankForm, ...read(forms)[key] }
  const edit = (patch: Partial<Form>) => update(forms, all => ({ ...all, [key]: { ...blankForm, ...all[key], ...patch } }))
  const info = read(targets)[key]
  const loadId = 'redriveTargets:' + key, moveId = 'redrive:' + key
  const load = () => loadRedriveTargets(vhost,queue)
  const target = (f.target || info?.suggested || '').trim()
  const count = parseRedriveCount(f.count)
  const shovel = !!info?.shovel && !f.strip
  const move = () => {
    if (!target || count === null) return
    return run(moveId, () => plugin.request('rmq.redrive', { vhost, from: queue, to: target, count, stripXDeath: f.strip }, { timeoutMs: 120_000 }),
      r => redriveSummary(r, target)).then(changed => { if (changed) onDone() })
  }
  const confirm = `Confirm move ${count === 'all' ? 'all' : count ?? '?'} message${count === 1 ? '' : 's'} to ${target || '?'}`
  return <KitBox className="d-redrive-card"><Collapsible defaultOpen={defaultOpen} title={defaultOpen ? "Redrive" : "Redrive messages"} description={defaultOpen ? undefined : "Move messages back to their source queue"} onChange={open => { if (open && !info && !isBusy(loadId)) void load() }}>
    <Stack gap="sm">
      {!info ? <Stack gap="xs">
        <Text muted size="xs">{isBusy(loadId) ? 'Loading queues…' : 'Queues not loaded.'}</Text>
        {isBusy(loadId) ? null : <Button size="sm" variant="outline" icon="refresh" onPress={() => { setStatus(loadId, {}); void load() }}>Load queues</Button>}
        <StatusLine id={loadId}/>
      </Stack> : <Stack gap="sm">
        <Text size="xs" muted>{info.suggested
          ? `Detected source: ${info.suggested} (${REASONS[info.reason ?? 'name']}).`
          : 'No source queue detected: pick the target queue.'}</Text>
        {info.queues.length <= MAX_SELECT
          ? <Select label="Target queue" placeholder="Choose a queue" value={target} options={info.queues.map(name => ({ value: name, label: name === info.suggested ? `${name} (detected)` : name }))} onChange={v => edit({ target: v })}/>
          : <Input label="Target queue" value={f.target || info.suggested || ''} placeholder="Queue name" onChange={v => edit({ target: v })}/>}
        <Input label="Messages to move" value={f.count} maxLength={6} invalid={count === null} onChange={v => edit({ count: v })}/>
        {count === null ? <Text tone="danger" size="xs">Enter "all" or a whole number 1–{MAX_REDRIVE}.</Text> : <Text muted size="xs">"all" moves until the queue is empty, at most {MAX_REDRIVE} per run.</Text>}
        <Switch label="Remove x-death headers" description="Strip x-death and x-first/last-death-* so the message looks fresh" checked={f.strip} onChange={v => edit({ strip: v })}/>
        <Collapsible title="How messages are moved"><Text muted size="xs">{info.shovel
          ? shovel ? 'The broker moves the messages with a temporary dynamic shovel (x-death headers are kept).'
            : 'A shovel cannot remove x-death headers, so messages are moved by get + republish in batches of 50.'
          : 'Shovel plugin not enabled: messages are moved by get + republish in batches of 50. A message that fails to publish goes back to this queue.'}</Text></Collapsible>
        <Box gap="sm">
          <TwoStep primary={defaultOpen} id={moveId} label={defaultOpen ? `Redrive ${count ?? "?"} messages` : "Move messages"} confirm={confirm} icon="refresh" onConfirm={() => { void move() }} busy={isBusy(moveId)} disabled={!target || count === null}/>
          {isBusy(moveId) ? <Text muted size="xs">Moving…</Text> : null}
        </Box>
        <StatusLine id={moveId}/>
      </Stack>}
    </Stack>
  </Collapsible></KitBox>
}
