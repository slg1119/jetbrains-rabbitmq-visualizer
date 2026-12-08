// "Live tap" section of the queue and exchange details: copies messages through a temporary
// orca.tap.* queue (src/tap.ts) and shows them as a live feed, newest on top.
// There are no component lifecycles, so a module timer polls once a second while a section is open
// and running, and stops a tap whose section has not been drawn for a few seconds (another view,
// another tab, the panel closed). The worker also stops a tap after 10 min without a poll, and the
// broker deletes the queue 60 s after the last one.
import { atom, read, update, plugin, files, Stack, Row, Text, Input, Card, KeyValue, CodeView } from 'orca'
import type { TapMessage, TapStartResult } from '../protocol-tap'
import { prettyPayload, type PeekMessage } from '../actions'
import { messageMatcher, exportMessages, safeFileName } from '../message-tools'
import { Badge, Button, KitBox, KitCollapsible, ListRow, MenuButton } from './kit'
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
  /** The binding copy cannot see this target; the firehose (vhost tracing) can. */
  firehoseOffer?: boolean
  /** This tap runs through the firehose. */
  firehose?: boolean
}
type Form = { routingKey: string; filter: string; selected: number | null; confirmFirehose?: boolean }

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

async function start(t: Target, firehose = false) {
  const v = read(views)[t.key] ?? blank
  if (v.phase === 'starting' || running(v)) return
  patch(t.key, { ...blank, phase: 'starting' })
  editForm(t.key, { confirmFirehose: false })
  const routingKey = formOf(t.key).routingKey.trim()
  const mode = firehose ? { mode: 'firehose' as const, confirmFirehose: true } : {}
  try {
    const r: TapStartResult = await plugin.request('rmq.tap.start', t.kind === 'queue'
      ? { vhost: t.vhost, queue: t.name, ...mode }
      : { vhost: t.vhost, exchange: t.name, ...(routingKey ? { routingKey } : {}), ...mode })
    seen.set(t.key, Date.now())
    patch(t.key, { phase: 'live', tapId: r.tapId, queue: r.queue, bindings: r.bindings, firehose })
    ensureTimer()
  } catch (e) {
    const error = errorText(e)
    patch(t.key, { phase: 'idle', error, firehoseOffer: !firehose && /firehose mode/i.test(error) })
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

export const TAP_EXPLAIN = 'Copies messages through a temporary queue orca.tap.* — consumers are not affected. Messages sent straight to a queue via the default exchange need the firehose.'
export const FIREHOSE_EXPLAIN = 'The firehose turns on message tracing for the whole vhost while this tap runs: every message published in the vhost is also copied to amq.rabbitmq.trace, which slows publishing. Use it on development brokers. Tracing goes back to its previous setting when you stop.'

/** The Live tap section of a queue (`kind` queue) or exchange detail. */
export function LiveTap({ kind, vhost, name, exchangeType }: { kind: Kind; vhost: string; name: string; exchangeType?: string }) {
  const key = tapKey(kind, vhost, name)
  seen.set(key, Date.now())
  const v = viewOf(key)
  const f = formOf(key)
  const open = isOpen(key)
  const t: Target = { key, kind, vhost, name }
  const reason = read(readOnly) ? 'Read-only mode is on: a live tap declares a temporary queue, so it is disabled.'
    : kind === 'exchange' && (!name || name === 'amq.default') ? 'The default exchange routes straight to queues, so a binding copy cannot see it; use the firehose below.'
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
  const defaultExchange = kind === 'exchange' && (!name || name === 'amq.default')
  const offerFirehose = !read(readOnly) && !isLive && !busy && !(kind === 'queue' && name.startsWith('orca.tap.')) && (v.firehoseOffer || defaultExchange)
  const firehoseOffer = offerFirehose ? <KitBox className="d-tap-firehose" gap="xs">
    <Text weight="medium" size="sm">Firehose</Text>
    <Text muted size="xs">{FIREHOSE_EXPLAIN}</Text>
    <Row wrap gap="sm">
      {f.confirmFirehose
        ? <><Button variant="danger" onPress={() => start(t, true)}>{`Turn on tracing for ${vhost} and start`}</Button><Button variant="secondary" onPress={() => editForm(key, { confirmFirehose: false })}>Cancel</Button></>
        : <Button variant="secondary" onPress={() => editForm(key, { confirmFirehose: true })}>Start with firehose…</Button>}
    </Row>
  </KitBox> : null
  const pause = <Button variant="secondary" disabled={!isLive} onPress={() => patch(key, cur => cur.paused
    ? { paused: false, messages: [...cur.held, ...cur.messages].slice(0, FEED_LIMIT), held: [] }
    : { paused: true })}>{v.paused ? 'Resume' : 'Pause'}</Button>
  const clear = <Button variant="secondary" disabled={!v.messages.length && !v.held.length} onPress={() => { patch(key, { messages: [], held: [], received: 0, dropped: 0, note: undefined }); editForm(key, { selected: null }) }}>Clear</Button>
  const inline = kind === 'exchange' && isLive
  const content = <KitBox className="f1-form" gap="md">
      <KitBox className="d-tap-target" direction="row" align="center" wrap gap="sm">
        {isLive && kind === 'exchange' && <KitBox className="d-tap-live" direction="row"><Text tone={v.paused ? 'warning' : 'success'} size="xs">{v.paused ? 'Paused' : 'Live'}</Text></KitBox>}<Text weight="medium" truncate>{name || '(default)'}</Text>
        <KitBox className={`d-topo-type d-topo-type-${exchangeType ?? kind}`}><Badge>{kind === 'exchange' ? exchangeType ?? kind : kind}</Badge></KitBox>
        {vhost !== '/' && <Text muted size="xs">{vhost}</Text>}
        {isLive && kind === 'exchange' && f.routingKey && <KitBox className="d-tap-key"><Text muted size="xs">{f.routingKey}</Text></KitBox>}
        <KitBox grow/>
        {inline && <Row align="center" gap="sm">{pause}{clear}<MenuButton id={key + ":actions"} icon="more" accessibleLabel="Tap actions" items={[{label:"Stop", onPress:()=>stop(key), disabled:busy},{label:"Export JSON",onPress:doExport,disabled:!shown.length}]}/></Row>}
        {(!isLive || kind === 'queue' || v.dropped > 0 || v.paused) && <Badge tone={isLive ? (v.paused || v.dropped ? 'warning' : 'success') : v.phase === 'ended' ? 'danger' : 'neutral'}>{status}</Badge>}
      </KitBox>
      <Text muted size="xs">{isLive && !v.firehose ? 'Copied through a temporary queue; producers are untouched.' : TAP_EXPLAIN}</Text>
      {reason ? <Text tone="warning" size="xs">{reason}</Text> : null}
      {!isLive && kind === 'exchange' && exchangeType !== 'fanout' && !reason ? <Input label="Routing key" placeholder={placeholderFor(exchangeType)} value={f.routingKey} disabled={isLive || busy}
        onChange={value => editForm(key, { routingKey: value })} onSubmit={() => { void start(t) }}/> : null}
      {!inline && <Row wrap gap="sm" justify="between">
        <KitBox direction="row" wrap gap="sm">
          {isLive || v.phase === 'stopping'
            ? <Button variant="secondary" icon="stop" disabled={busy} onPress={() => stop(key)}>Stop</Button>
            : <Button variant="primary" icon="play" disabled={!!reason || busy} onPress={() => start(t)}>Start</Button>}
          {pause}{clear}
          <Button variant="secondary" icon="download" disabled={!shown.length} onPress={doExport}>Export JSON</Button>
        </KitBox>
      </Row>}
      {isLive && v.queue ? <Text muted size="xs">{v.firehose ? `Firehose: tracing is on for vhost ${vhost} until you stop; copies go into ${v.queue}.` : `Copying ${v.bindings} binding${v.bindings === 1 ? '' : 's'} into ${v.queue}.`}</Text> : null}
      {firehoseOffer}
      {v.error ? <Text tone="danger" size="xs">{v.error}</Text> : null}
      {v.note ? <Text muted size="xs">{v.note}</Text> : null}
      {showFeed ? <Row align="center" gap="sm"><KitBox grow><Input label="Filter feed" labelHidden type="search" placeholder="Routing key or payload contains…" value={f.filter} invalid={!!matcher.error} onChange={value => editForm(key, { filter: value })}/></KitBox><Text muted size="xs">{isLive && !v.paused ? `${v.messages.filter(m => m.ts >= Date.now()-1000).length}/s · ` : ''}{v.messages.length} kept</Text></Row> : null}
      {matcher.error ? <Text tone="danger" size="xs">{matcher.error}</Text> : null}
      {showFeed ? <KitBox className="d-tap-feed" gap="none">
        {shown.length ? shown.map(m => <KitBox className={'d-tap-message' + (picked?.seq === m.seq ? ' selected' : '')} gap="none">
          <ListRow title={m.routingKey || '(empty)'} meta={m.payload.slice(0, 240)}
            trailing={<Text muted size="xs">{clock(m.ts)} · {size(m.bytes)}</Text>}
            onPress={() => editForm(key, { selected: picked?.seq === m.seq ? null : m.seq })}/>
          {picked?.seq === m.seq && <Expanded m={m}/>}
        </KitBox>) : <Text muted size="xs">{matcher.active ? 'No message matches the filter.' : isLive ? 'Waiting for messages…' : 'No messages.'}</Text>}
      </KitBox> : null}
      {matcher.active && v.messages.length ? <Text muted size="xs">{`${shown.length} of ${v.messages.length} match`}</Text> : null}
      {v.messages.length >= FEED_LIMIT ? <Text muted size="xs">{`Showing the newest ${FEED_LIMIT}; older ones drop off.`}</Text> : null}
    </KitBox>
  return <KitBox className="d-tap-section">{inline && open ? content :
    <KitCollapsible titleIcon={kind === "exchange" ? "eye" : undefined} title="Live tap" description="Watch messages as they arrive" open={open} onChange={onOpen}>{content}</KitCollapsible>}</KitBox>
}
