// "Redrive messages": move messages from this queue (usually a DLQ) back to its source queue.
import { atom, read, update, plugin, Stack, Text, Input, Select, Checkbox, Collapsible, Button, Box } from 'orca'
import { parseRedriveCount, redriveSummary, MAX_REDRIVE, type RedriveTargets } from '../message-tools'
import { run, StatusLine, TwoStep, isBusy, setStatus } from './common'

type Form = { target: string; count: string; strip: boolean }
const blankForm: Form = { target: '', count: 'all', strip: true }
const forms = atom<Record<string, Form>>('redriveForms', {})
const targets = atom<Record<string, RedriveTargets>>('redriveTargets', {})

/** A Select draws at most 500 options; past that the target is typed. */
const MAX_SELECT = 400
const REASONS = { 'dead-letter-routing-key': 'its x-dead-letter-routing-key names this queue', name: 'matched by name' } as const

export function Redrive({ vhost, queue, onDone }: { vhost: string; queue: string; onDone: () => void }) {
  const key = JSON.stringify([vhost, queue])
  const f = { ...blankForm, ...read(forms)[key] }
  const edit = (patch: Partial<Form>) => update(forms, all => ({ ...all, [key]: { ...blankForm, ...all[key], ...patch } }))
  const info = read(targets)[key]
  const loadId = 'redriveTargets:' + key, moveId = 'redrive:' + key
  const load = () => run(loadId, () => plugin.request('rmq.redriveTargets', { vhost, queue }), r => {
    update(targets, all => ({ ...all, [key]: r }))
    return {}
  })
  const target = (f.target || info?.suggested || '').trim()
  const count = parseRedriveCount(f.count)
  const shovel = !!info?.shovel && !f.strip
  const move = () => {
    if (!target || count === null) return
    return run(moveId, () => plugin.request('rmq.redrive', { vhost, from: queue, to: target, count, stripXDeath: f.strip }, { timeoutMs: 120_000 }),
      r => redriveSummary(r, target)).then(changed => { if (changed) onDone() })
  }
  const confirm = `Confirm move ${count === 'all' ? 'all' : count ?? '?'} message${count === 1 ? '' : 's'} to ${target || '?'}`
  return <Collapsible title="Redrive messages" description="Move messages back to their source queue" onChange={open => { if (open && !info && !isBusy(loadId)) void load() }}>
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
        <Checkbox label="Remove x-death headers" description="Strip x-death and x-first/last-death-* so the message looks fresh" checked={f.strip} onChange={v => edit({ strip: v })}/>
        <Text muted size="xs">{info.shovel
          ? shovel ? 'The broker moves the messages with a temporary dynamic shovel (x-death headers are kept).'
            : 'A shovel cannot remove x-death headers, so messages are moved by get + republish in batches of 50.'
          : 'Shovel plugin not enabled: messages are moved by get + republish in batches of 50. A message that fails to publish goes back to this queue.'}</Text>
        <Box gap="sm">
          <TwoStep id={moveId} label="Move messages" confirm={confirm} icon="refresh" onConfirm={() => { void move() }} busy={isBusy(moveId)} disabled={!target || count === null}/>
          {isBusy(moveId) ? <Text muted size="xs">Moving…</Text> : null}
        </Box>
        <StatusLine id={moveId}/>
      </Stack>}
    </Stack>
  </Collapsible>
}
