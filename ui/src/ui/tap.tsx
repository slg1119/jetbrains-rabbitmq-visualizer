// "Live tap" section of the queue and exchange details: copies messages through a temporary
// orca.tap.* queue (src/tap.ts) and shows them as a live feed, newest on top.
// There are no component lifecycles, so a module timer polls once a second while a section is open
// and running, and stops a tap whose section has not been drawn for a few seconds (another view,
// another tab, the panel closed). The worker also stops a tap after 10 min without a poll, and the
// broker deletes the queue 60 s after the last one.
import { atom, read, update, plugin, files, Stack, Row, Text, Badge, Button, Input, Collapsible, Table, Card, KeyValue, CodeView } from 'orca'
import type { TapMessage, TapStartResult } from '../protocol-tap'
import { prettyPayload, type PeekMessage } from '../actions'
import { messageMatcher, exportMessages, safeFileName } from '../message-tools'
import { readOnly } from './actions'

export const FEED_LIMIT = 200
const HELD_LIMIT = 1000
const POLL_MAX = 100
const MAX_FAILURES = 5
const DISPLAY_BUDGET = 64 * 1024
/** Tests shorten these. */
export const tapTiming = { pollMs: 1000, staleMs: 5000 }

type Kind = 'queue' | 'exchange'
type Phase = 'idle' | 'starting' | 'live' | 'stopping' | 'ended'
export type TapView = {
  phase: Phase
  tapId?: string
  queue?: string
  bindings?: number
  paused: boolean
  messages: TapMessage[]
  held: TapMessage[]
  received: number
  dropped: number
  failures: number
  /** Grows on every poll, so each poll redraws the section (that redraw is how a drawn section is told from a gone one). */
  beat: number
  error?: string
  note?: string
}
type Form = { routingKey: string; filter: string; selected: number | null }

const blank: TapView = { phase: 'idle', paused: false, messages: [], held: [], received: 0, dropped: 0, failures: 0, beat: 0 }
const blankForm: Form = { routingKey: '', filter: '', selected: null }

const views = atom<Record<string, TapView>>('tapViews', {})
const forms = atom<Record<string, Form>>('tapForms', {})
const opened = atom<Record<string, boolean>>('tapOpen', {})
/** Check scenarios only: a still frame cannot press Start, so a scenario may seed an open feed here. */
export type TapCheckSeed = Record<string, { open?: boolean; view?: Partial<TapView>; form?: Partial<Form> }>
const checkSeed = atom<TapCheckSeed | null>('tapCheckSeed', null, { persist: 'plugin' })

type Target = { key: string; kind: Kind; vhost: string; name: string }
/** When each section was last drawn. */
const seen = new Map<string, number>()
let timer: ReturnType<typeof setInterval> | undefined

export const tapKey = (kind: Kind, vhost: string, name: string) => JSON.stringify(['tap', kind, vhost, name])

const viewOf = (key: string): TapView => read(views)[key] ?? { ...blank, ...read(checkSeed)?.[key]?.view }
const formOf = (key: string): Form => read(forms)[key] ?? { ...blankForm, ...read(checkSeed)?.[key]?.form }
const isOpen = (key: string) => read(opened)[key] ?? read(checkSeed)?.[key]?.open ?? false
const running = (v: TapView) => v.phase === 'live' && !!v.tapId
const patch = (key: string, change: Partial<TapView> | ((v: TapView) => Partial<TapView>)) =>
  update(views, all => {
    const current = all[key] ?? blank
    return { ...all, [key]: { ...current, ...(typeof change === 'function' ? change(current) : change) } }
  })
const editForm = (key: string, change: Partial<Form>) => update(forms, all => ({ ...all, [key]: { ...blankForm, ...all[key], ...change } }))
/** The PeekMessage view of a tap message, for the shared filter and export helpers. */
const tapAsPeek = (m: TapMessage): PeekMessage => ({
  payload: m.payload, encoding: m.payloadEncoding, bytes: m.bytes, redelivered: m.redelivered, exchange: m.exchange,
  routingKey: m.routingKey, properties: m.properties, remaining: 0, ...(m.truncated ? { payloadTruncated: true } : {})
})
const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e)) || 'Request failed'

/** Poll answers come oldest first; the feed is newest first, at most `limit`. */
const newestFirst = (incoming: TapMessage[], current: TapMessage[], limit: number) => [...[...incoming].reverse(), ...current].slice(0, limit)

async function start(t: Target) {
  const v = read(views)[t.key] ?? blank
  if (v.phase === 'starting' || running(v)) return
  patch(t.key, { ...blank, phase: 'starting' })
  const routingKey = formOf(t.key).routingKey.trim()
  try {
    const r: TapStartResult = await plugin.request('rmq.tap.start', t.kind === 'queue'
      ? { vhost: t.vhost, queue: t.name }
      : { vhost: t.vhost, exchange: t.name, ...(routingKey ? { routingKey } : {}) })
    seen.set(t.key, Date.now())
    patch(t.key, { phase: 'live', tapId: r.tapId, queue: r.queue, bindings: r.bindings })
    ensureTimer()
  } catch (e) {
    patch(t.key, { phase: 'idle', error: errorText(e) })
  }
}

async function stop(key: string, note?: string) {
  const v = read(views)[key]
  if (!v?.tapId || v.phase === 'stopping') return
  patch(key, { phase: 'stopping' })
  try {
    await plugin.request('rmq.tap.stop', { tapId: v.tapId })
    patch(key, { phase: 'idle', tapId: undefined, note })
  } catch (e) {
    patch(key, { phase: 'idle', tapId: undefined, error: errorText(e) })
  }
}

async function pollOne(key: string) {
  const v = read(views)[key]
  if (!v || !running(v)) return
  try {
    const r = await plugin.request('rmq.tap.poll', { tapId: v.tapId as string, max: POLL_MAX })
    patch(key, current => {
      if (current.tapId !== v.tapId) return {}
      const base: Partial<TapView> = { failures: 0, error: undefined, beat: current.beat + 1, received: current.received + r.messages.length, dropped: current.dropped + r.dropped }
      const moved: Partial<TapView> = current.paused
        ? { held: newestFirst(r.messages, current.held, HELD_LIMIT) }
        : { messages: newestFirst(r.messages, current.messages, FEED_LIMIT) }
      if (!r.active) return { ...base, ...moved, phase: 'ended', tapId: undefined, note: 'The tap queue is gone (it expired or was deleted). Start again to keep watching.' }
      return { ...base, ...moved }
    })
  } catch (e) {
    patch(key, current => current.tapId !== v.tapId ? {} : current.failures + 1 >= MAX_FAILURES
      ? { phase: 'ended', tapId: undefined, failures: 0, error: `Stopped after ${MAX_FAILURES} failed polls: ${errorText(e)}` }
      : { failures: current.failures + 1, beat: current.beat + 1, error: errorText(e) })
  }
}

/** One tick: poll the open, live sections; stop the ones closed or no longer drawn. */
export async function tick(now = Date.now()) {
  const all = read(views)
  const live = Object.keys(all).filter(key => running(all[key]))
  await Promise.all(live.map(key => !isOpen(key) || now - (seen.get(key) ?? 0) > tapTiming.staleMs ? stop(key) : pollOne(key)))
  if (!Object.values(read(views)).some(v => running(v) || v.phase === 'starting')) {
    clearInterval(timer)
    timer = undefined
  }
}

function ensureTimer() {
  if (timer) return
  timer = setInterval(() => { void tick() }, tapTiming.pollMs)
}

/** Stops every running tap and the timer (tests; a panel that ends takes its timer with it). */
export async function disposeTaps() {
  const all = read(views)
  await Promise.all(Object.keys(all).filter(key => all[key].tapId).map(key => stop(key)))
  clearInterval(timer)
  timer = undefined
}

const pad = (n: number, w = 2) => String(n).padStart(w, '0')
const clock = (ts: number) => { const d = new Date(ts); return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}` }
const size = (bytes: number) => bytes < 1024 ? `${bytes} B` : bytes < 1024 * 1024 ? `${(bytes / 1024).toFixed(1)} KiB` : `${(bytes / 1024 / 1024).toFixed(1)} MiB`

function Expanded({ m }: { m: TapMessage }) {
  const pretty = prettyPayload(m.payload, m.payloadEncoding)
  const code = pretty.code.length > DISPLAY_BUDGET ? pretty.code.slice(0, DISPLAY_BUDGET) : pretty.code
  return <Card title={`Message #${m.seq}`}>
    <Stack gap="xs">
      <KeyValue items={[
        { label: 'Time', value: clock(m.ts) },
        { label: 'Exchange', value: m.exchange || '(AMQP default)' },
        { label: 'Routing key', value: m.routingKey, code: true },
        { label: 'Redelivered', value: m.redelivered ? 'Yes' : 'No' },
        { label: 'Properties', value: JSON.stringify(m.properties), code: true },
        { label: 'Payload', value: `${m.bytes} bytes, ${m.payloadEncoding}${m.truncated ? ' (truncated)' : ''}` }
      ]}/>
      {code ? <CodeView label={`Message ${m.seq} payload`} code={code} language={pretty.json ? 'json' : undefined} wrap maxHeight="md"/> : <Text muted size="xs">(empty payload)</Text>}
      {code.length < pretty.code.length ? <Text muted size="xs">{`Showing the first ${code.length} characters.`}</Text> : null}
    </Stack>
  </Card>
}

function placeholderFor(type: string | undefined) {
  switch (type) {
    case 'topic': return '# (everything)'
    case 'headers': return '{"x-match":"any","type":"order"}, or empty to copy the bindings'
    case 'direct': return 'empty copies every bound key'
    default: return 'empty copies the existing bindings'
  }
}

export const TAP_EXPLAIN = 'Copies messages through a temporary queue orca.tap.* — consumers are not affected. Not available for messages sent straight to a queue via the default exchange.'

/** The Live tap section of a queue (`kind` queue) or exchange detail. */
export function LiveTap({ kind, vhost, name, exchangeType }: { kind: Kind; vhost: string; name: string; exchangeType?: string }) {
  const key = tapKey(kind, vhost, name)
  seen.set(key, Date.now())
  const v = viewOf(key)
  const f = formOf(key)
  const open = isOpen(key)
  const t: Target = { key, kind, vhost, name }
  const reason = read(readOnly) ? 'Read-only mode is on: a live tap declares a temporary queue, so it is disabled.'
    : kind === 'exchange' && (!name || name === 'amq.default') ? 'The default exchange cannot be tapped: it routes straight to queues.'
    : kind === 'queue' && name.startsWith('orca.tap.') ? 'This queue is a live tap itself.'
    : null
  const isLive = running(v)
  const busy = v.phase === 'starting' || v.phase === 'stopping'
  const matcher = messageMatcher(f.filter)
  const shown = matcher.active ? v.messages.filter(m => matcher.test(tapAsPeek(m))) : v.messages
  const picked = f.selected === null ? undefined : v.messages.find(m => m.seq === f.selected)
  const status = isLive
    ? `${v.paused ? 'paused' : 'live'} · ${v.received} msg${v.received === 1 ? '' : 's'}${v.dropped ? ` · dropped ${v.dropped}` : ''}${v.paused && v.held.length ? ` · ${v.held.length} held` : ''}`
    : v.phase === 'starting' ? 'starting…' : v.phase === 'stopping' ? 'stopping…' : v.phase === 'ended' ? 'ended' : 'off'
  const onOpen = (next: boolean) => {
    update(opened, all => ({ ...all, [key]: next }))
    if (!next && v.tapId) void stop(key)
  }
  const doExport = async () => {
    const label = kind === 'queue' ? name : `exchange:${name || '(default)'}`
    const data = exportMessages(vhost, label, shown.map(tapAsPeek), matcher.active ? f.filter : '', Date.now())
    try {
      const r = await files.saveAs({ suggestedName: `${safeFileName(name || 'default')}-tap.json`, mimeType: 'application/json', data })
      patch(key, { note: r.status === 'saved' ? `Exported ${shown.length} message${shown.length === 1 ? '' : 's'}.` : 'Export cancelled.', error: undefined })
    } catch (e) { patch(key, { error: errorText(e) }) }
  }
  const showFeed = v.messages.length > 0 || isLive
  return <Collapsible title="Live tap" description="Watch messages as they arrive" open={open} onChange={onOpen}>
    <Stack gap="sm">
      <Text muted size="xs">{TAP_EXPLAIN}</Text>
      {reason ? <Text tone="warning" size="xs">{reason}</Text> : null}
      {kind === 'exchange' && exchangeType !== 'fanout' && !reason ? <Input label="Routing key" placeholder={placeholderFor(exchangeType)} value={f.routingKey} disabled={isLive || busy}
        onChange={value => editForm(key, { routingKey: value })} onSubmit={() => { void start(t) }}/> : null}
      <Row wrap gap="sm" justify="between">
        <Row wrap gap="sm">
          {isLive || v.phase === 'stopping'
            ? <Button tone="danger" icon="stop" disabled={busy} onPress={() => stop(key)}>Stop</Button>
            : <Button icon="play" disabled={!!reason || busy} onPress={() => start(t)}>Start</Button>}
          <Button variant="outline" disabled={!isLive} onPress={() => patch(key, cur => cur.paused
            ? { paused: false, messages: [...cur.held, ...cur.messages].slice(0, FEED_LIMIT), held: [] }
            : { paused: true })}>{v.paused ? 'Resume' : 'Pause'}</Button>
          <Button variant="outline" disabled={!v.messages.length && !v.held.length} onPress={() => { patch(key, { messages: [], held: [], received: 0, dropped: 0, note: undefined }); editForm(key, { selected: null }) }}>Clear</Button>
          <Button variant="outline" icon="download" disabled={!shown.length} onPress={doExport}>Export JSON</Button>
        </Row>
        <Badge tone={isLive ? (v.paused || v.dropped ? 'warning' : 'success') : v.phase === 'ended' ? 'danger' : 'neutral'}>{status}</Badge>
      </Row>
      {isLive && v.queue ? <Text muted size="xs">{`Copying ${v.bindings} binding${v.bindings === 1 ? '' : 's'} into ${v.queue}.`}</Text> : null}
      {v.error ? <Text tone="danger" size="xs">{v.error}</Text> : null}
      {v.note ? <Text muted size="xs">{v.note}</Text> : null}
      {showFeed ? <Input label="Filter feed" type="search" placeholder="text, or /regex/i" value={f.filter} invalid={!!matcher.error} onChange={value => editForm(key, { filter: value })}/> : null}
      {matcher.error ? <Text tone="danger" size="xs">{matcher.error}</Text> : null}
      {showFeed ? <Table label="Live tap feed" columns={[
        { key: 'time', label: 'Time' },
        { key: 'route', label: 'Exchange → routing key', minWidth: 'md' },
        { key: 'size', label: 'Size', align: 'end', hideBelow: 'sm' },
        { key: 'redelivered', label: 'Redelivered', align: 'end', hideBelow: 'md' }
      ]} rows={shown.map(m => ({ key: String(m.seq), cells: { time: clock(m.ts), route: `${m.exchange || '(default)'} → ${m.routingKey || '(empty)'}`, size: size(m.bytes), redelivered: m.redelivered } }))}
        selectionMode="single" selected={picked ? [String(picked.seq)] : []}
        onSelectionChange={({ keys }) => editForm(key, { selected: keys[0] === undefined ? null : Number(keys[0]) })}
        emptyText={matcher.active ? 'No message matches the filter.' : isLive ? 'Waiting for messages…' : 'No messages.'} maxHeight="md"/> : null}
      {matcher.active && v.messages.length ? <Text muted size="xs">{`${shown.length} of ${v.messages.length} match`}</Text> : null}
      {picked ? <Expanded m={picked}/> : null}
      {v.messages.length >= FEED_LIMIT ? <Text muted size="xs">{`Showing the newest ${FEED_LIMIT}; older ones drop off.`}</Text> : null}
    </Stack>
  </Collapsible>
}
