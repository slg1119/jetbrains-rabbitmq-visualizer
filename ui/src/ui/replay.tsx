import { atom, read, update, set, plugin, Text, Input, Select, Checkbox, Separator } from 'orca'
import { parseExport, type ReplayMessage } from '../message-tools'
import { formatBytes } from '../model'
import { Button, KitBox } from './kit'
import { disarm, isBusy, run, setStatus, StatusLine, TwoStep } from './common'
import type { ReplayProgress } from '../protocol-replay'

type Draft = { messages: ReplayMessage[]; keep: boolean; routingKey: string; rate: string; fileName?: string; messageGroupId?: string }
const drafts = atom<Record<string, Draft>>({})
const active = atom<string | null>(null)
const progress = atom<ReplayProgress | null>(null)
const targetKey = (vhost: string, exchange: string, queue?: string) => JSON.stringify([vhost, exchange, queue])
const defaults = (queue?: string): Draft => ({ messages: [], keep: queue === undefined, routingKey: queue ?? '', rate: '50' })

/** Shared entry point for the browser file picker and tests. */
export function loadReplayText(vhost: string, exchange: string, queue: string | undefined, text: string, fileName?: string) {
  const key = targetKey(vhost, exchange, queue)
  disarm()
  try {
    const messages = parseExport(text)
    if (!messages.length || messages.length > 1000) throw new Error('Choose an export containing 1–1000 messages.')
    update(drafts, all => ({ ...all, [key]: { ...defaults(queue), ...all[key], messages, fileName } }))
    setStatus('replay:' + key, {})
  } catch (e) {
    update(drafts, all => ({ ...all, [key]: defaults(queue) }))
    setStatus('replay:' + key, { tone: 'danger', text: e instanceof Error ? e.message : 'Could not read message export.' })
  }
}

export function setupReplay() {
  return plugin.on('rmq.replay.progress', value => {
    if (read(active) !== null) set(progress, value)
  })
}
function sizeOf(messages: ReplayMessage[]) {
  return messages.reduce((n, m) => n + (m.payloadEncoding === 'base64'
    ? Math.max(0, Math.floor(m.payload.replace(/\s/g, '').replace(/=+$/, '').length * 3 / 4))
    : new TextEncoder().encode(m.payload).length), 0)
}

export function PublishFromFile({ vhost, exchange, queue, onDone, sqs = false }: { vhost: string; exchange: string; queue?: string; sqs?: boolean; onDone: () => void }) {
  const key = targetKey(vhost, exchange, queue), id = 'replay:' + key
  const d = read(drafts)[key] ?? defaults(queue)
  const edit = (patch: Partial<Draft>) => { disarm(); update(drafts, all => ({ ...all, [key]: { ...d, ...patch } })) }
  const busy = isBusy(id), locked = read(active) !== null
  const choose = () => {
    if (typeof document === 'undefined') return
    const input = document.createElement('input')
    input.type = 'file'
    input.accept = '.json,application/json'
    input.hidden = true
    input.addEventListener('change', async () => {
      try {
        const file = input.files?.[0]
        if (file) loadReplayText(vhost, exchange, queue, await file.text(), file.name)
      } catch {
        edit({ messages: [] })
        setStatus(id, { tone: 'danger', text: 'Could not read the selected file.' })
      }
    }, { once: true })
    input.click()
  }
  const messages = d.messages.map(m => ({ ...m, routingKey: queue ?? (d.keep ? m.routingKey ?? d.routingKey : d.routingKey) }))
  const fifo = sqs && queue?.endsWith('.fifo')
  const groupId = d.messageGroupId?.trim()
  const missingGroup = fifo && !groupId && messages.some(({ properties }) => {
    const archived = properties?.sqs as { messageGroupId?: unknown } | undefined
    return typeof archived?.messageGroupId !== 'string' || !archived.messageGroupId.trim()
  })
  const invalid = (!exchange || exchange === 'amq.default') && messages.some(m => !m.routingKey)
  const publish = async () => {
    if (read(active) !== null || invalid || missingGroup || !messages.length) return
    set(active, key)
    set(progress, { sent: 0, total: messages.length })
    try {
      if (await run(id, () => plugin.request('rmq.replay', {
        vhost, exchange, messages, ratePerSecond: Number(d.rate),
        ...(fifo ? { fileName: d.fileName, ...(groupId ? { sqs: { messageGroupId: groupId } } : {}) } : {})
      }, { timeoutMs: 120_000 }), r => ({ tone: r.unrouted ? 'warning' : 'success', text: `Sent ${r.sent} · routed ${r.routed} · unrouted ${r.unrouted}` }))) onDone()
    } finally { set(active, null); set(progress, null) }
  }
  const p = read(progress)
  return <KitBox className="d-file-replay" gap="sm">
    <Separator/>
    <Button disabled={locked} onPress={choose}>Publish from file…</Button>
    {d.messages.length > 0 && <KitBox className="f1-form f1-panel" gap="md">
      <Text weight="medium">{d.messages.length} {d.messages.length === 1 ? 'message' : 'messages'} · first routing key {d.messages[0].routingKey || '(empty)'} · {formatBytes(sizeOf(d.messages))} total</Text>
      <Text muted size="xs">Target: {sqs ? queue : (exchange || '(AMQP default)') + (queue !== undefined ? ' → ' + queue : '')} · {vhost}</Text>
      {queue === undefined && <Checkbox label="Keep each message’s routing key" checked={d.keep} disabled={locked} onChange={keep => edit({ keep })}/>}
      {queue === undefined && <Input label={d.keep ? 'Fallback routing key' : 'Routing key for all messages'} value={d.routingKey} disabled={locked} onChange={routingKey => edit({ routingKey })}/>}
      {fifo && <Input label="Message group id" value={d.messageGroupId ?? ''} disabled={locked} invalid={missingGroup} onChange={messageGroupId => edit({ messageGroupId })}/>}
      <Select label="Rate (messages per second)" value={d.rate} disabled={locked} options={[{value:'10',label:'10'},{value:'50',label:'50'},{value:'500',label:'Unlimited (server cap: 500/s)'}]} onChange={rate => edit({ rate })}/>
      {invalid && <Text tone="danger" size="xs">The default exchange requires a routing key for every message.</Text>}
      <TwoStep primary id={id} label={`Publish ${d.messages.length} ${d.messages.length === 1 ? 'message' : 'messages'}`} confirm={`Confirm publish ${d.messages.length} ${d.messages.length === 1 ? 'message' : 'messages'}`} disabled={locked || invalid || missingGroup} busy={busy} onConfirm={publish}/>
      {busy && p && <Text muted>{p.sent} / {p.total}</Text>}
    </KitBox>}
    <StatusLine id={id}/>
  </KitBox>
}
