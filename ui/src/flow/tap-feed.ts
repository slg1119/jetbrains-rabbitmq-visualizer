// "Tap messages" for the live flow view: starts a tap on an exchange/queue path (rmq.tap.*, owned by
// src/handlers/tap.ts), polls it every second while the feed is open and visible, and stops it on
// close or unload. Broker data only ever reaches the DOM through textContent.
import type { TapMessage, TapPollResult, TapStartResult, TapTarget } from '../protocol-tap'

export const TAP_POLL_MS = 1000
/** Messages kept in the feed, newest first. */
export const MAX_FEED = 300
const PREVIEW = 160

export type TapSource = {
  tapStart(target: TapTarget): Promise<TapStartResult>
  tapPoll(input: { tapId: string; max?: number }): Promise<TapPollResult>
  tapStop(input: { tapId: string }): Promise<unknown>
}

// ---------------------------------------------------------------------------
// Pure helpers (tests run them)

/** Newest first, at most `max`; messages already held (same seq) are not added twice. */
export function mergeFeed(feed: readonly TapMessage[], incoming: readonly TapMessage[], max = MAX_FEED): TapMessage[] {
  const seen = new Set(feed.map(m => m.seq))
  const fresh = incoming.filter(m => !seen.has(m.seq)).sort((a, b) => b.seq - a.seq)
  return [...fresh, ...feed].slice(0, max)
}

/** The payload as text: UTF-8 when it decodes, else a hex dump of the first bytes. */
export function payloadText(m: Pick<TapMessage, 'payload' | 'payloadEncoding'>): { text: string; binary: boolean } {
  if (m.payloadEncoding !== 'base64') return { text: m.payload, binary: false }
  let bytes: Uint8Array
  try { bytes = Uint8Array.from(atob(m.payload), c => c.charCodeAt(0)) } catch { return { text: m.payload, binary: true } }
  try { return { text: new TextDecoder('utf-8', { fatal: true }).decode(bytes), binary: false } }
  catch { return { text: Array.from(bytes.slice(0, 64), b => b.toString(16).padStart(2, '0')).join(' ') + (bytes.length > 64 ? ' …' : ''), binary: true } }
}

/** JSON pretty-printed when it parses, else the text as is. */
export function prettyPayload(text: string): string {
  const t = text.trim()
  if (!(t.startsWith('{') || t.startsWith('['))) return text
  try { return JSON.stringify(JSON.parse(t), null, 2) } catch { return text }
}

export function preview(text: string, max = PREVIEW): string {
  const flat = text.replace(/\s+/g, ' ').trim()
  return flat.length > max ? flat.slice(0, max - 1) + '…' : flat
}

export function describeTarget(t: TapTarget): string {
  const x = t.exchange === undefined ? null : t.exchange || '(AMQP default)'
  const parts = [x && `exchange ${x}`, t.queue && `queue ${t.queue}`, t.routingKey && `key ${t.routingKey}`].filter(Boolean)
  return `${parts.join(' → ')}${t.vhost && t.vhost !== '/' ? ` (${t.vhost})` : ''}`
}

/** A tap error code → what to tell the person. */
export function tapErrorText(error: unknown): string {
  const code = (error as { code?: unknown } | null)?.code
  const message = error instanceof Error ? error.message : String(error)
  if (code === 'not_permitted') return 'Tapping is off: read-only mode is on for this broker. ' + message
  if (code === 'unsupported') return 'This path cannot be tapped (the default exchange routes by queue name only). ' + message
  if (code === 'limit') return 'Too many taps are open; close one first. ' + message
  if (code === 'unknown_method') return 'This version of the plugin has no tap support yet.'
  return message
}

const time = (ts: number) => {
  const d = new Date(ts)
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}:${String(d.getSeconds()).padStart(2, '0')}.${String(d.getMilliseconds()).padStart(3, '0')}`
}

// ---------------------------------------------------------------------------
// The feed

export class TapFeed {
  private tapId: string | null = null
  private feed: TapMessage[] = []
  private dropped = 0
  private active = false
  private paused = false
  private visible = true
  private flying = false
  private closed = false
  private timer: ReturnType<typeof setTimeout> | undefined
  private expanded = new Set<number>()
  private status: HTMLElement
  private list: HTMLElement
  private pauseButton: HTMLButtonElement

  private root: HTMLElement
  private source: TapSource
  private onClose: () => void
  readonly target: TapTarget

  constructor(root: HTMLElement, source: TapSource, target: TapTarget, onClose: () => void) {
    this.root = root; this.source = source; this.target = target; this.onClose = onClose
    root.replaceChildren()
    root.hidden = false
    const head = el('div', 'tap-head')
    const title = el('div', 'tap-title')
    title.append(el('strong', '', 'Tap'), el('span', 'tap-target', describeTarget(target)))
    this.status = el('div', 'tap-status', 'Starting…')
    const actions = el('div', 'tap-actions')
    this.pauseButton = button('Pause', () => this.togglePause())
    actions.append(this.pauseButton, button('Clear', () => { this.feed = []; this.expanded.clear(); this.render() }), button('Close', () => this.close()))
    head.append(title, actions)
    this.list = el('div', 'tap-list')
    this.list.setAttribute('role', 'log')
    root.append(head, this.status, this.list)
    void this.start()
  }

  private async start() {
    try {
      const started = await this.source.tapStart(this.target)
      if (this.closed) { void this.source.tapStop({ tapId: started.tapId }).catch(() => {}); return }
      this.tapId = started.tapId
      this.active = true
      this.setStatus(`Listening through ${started.bindings} binding${started.bindings === 1 ? '' : 's'}. Messages are copied, never consumed.`)
      this.schedule(0)
    } catch (error) {
      this.setStatus(tapErrorText(error), true)
    }
  }

  private schedule(ms = TAP_POLL_MS) {
    clearTimeout(this.timer)
    if (this.closed || !this.active || this.paused || !this.visible) return
    this.timer = setTimeout(() => void this.poll(), ms)
  }

  private async poll() {
    if (this.flying || !this.tapId || this.closed) return
    this.flying = true
    try {
      const answer = await this.source.tapPoll({ tapId: this.tapId, max: 100 })
      if (this.closed) return
      this.dropped += answer.dropped
      if (answer.messages.length) { this.feed = mergeFeed(this.feed, answer.messages); this.render() }
      if (!answer.active) { this.active = false; this.setStatus('The tap ended (its queue is gone or it timed out).', true) }
      else this.setStatus(`${this.feed.length} message${this.feed.length === 1 ? '' : 's'}${this.dropped ? ` · ${this.dropped} dropped (feed full)` : ''}`)
    } catch (error) {
      this.setStatus(tapErrorText(error), true)
    } finally {
      this.flying = false
      this.schedule()
    }
  }

  /** Polling pauses while the panel is hidden; the tap keeps buffering on the worker side. */
  setVisible(visible: boolean) {
    this.visible = visible
    if (visible) this.schedule(0)
    else clearTimeout(this.timer)
  }

  private togglePause() {
    this.paused = !this.paused
    this.pauseButton.textContent = this.paused ? 'Resume' : 'Pause'
    this.pauseButton.setAttribute('aria-pressed', String(this.paused))
    if (!this.paused) this.schedule(0)
  }

  close() {
    if (this.closed) return
    this.closed = true
    clearTimeout(this.timer)
    if (this.tapId) void this.source.tapStop({ tapId: this.tapId }).catch(() => {})
    this.tapId = null
    this.root.hidden = true
    this.root.replaceChildren()
    this.onClose()
  }

  private setStatus(text: string, problem = false) {
    this.status.textContent = text
    this.status.classList.toggle('problem', problem)
  }

  private render() {
    const rows = this.feed.map(m => {
      const row = el('div', 'tap-row')
      const { text, binary } = payloadText(m)
      const head = el('button', 'tap-row-head')
      head.type = 'button'
      head.setAttribute('aria-expanded', String(this.expanded.has(m.seq)))
      head.append(
        el('span', 'tap-time', time(m.ts)),
        el('span', 'tap-key', m.routingKey || '(no key)'),
        el('span', 'tap-bytes', `${m.bytes} B${m.truncated ? ' (cut)' : ''}`),
        ...(m.redelivered ? [el('span', 'tap-badge', 'redelivered')] : [])
      )
      head.onclick = () => {
        if (this.expanded.has(m.seq)) this.expanded.delete(m.seq); else this.expanded.add(m.seq)
        this.render()
      }
      row.append(head, el('div', binary ? 'tap-preview binary' : 'tap-preview', preview(text)))
      if (this.expanded.has(m.seq)) {
        const body = el('div', 'tap-body')
        const props = Object.keys(m.properties).length ? JSON.stringify(m.properties, null, 2) : '{}'
        body.append(el('div', 'tap-label', `exchange ${m.exchange || '(AMQP default)'} · properties`), el('pre', '', props), el('div', 'tap-label', binary ? 'payload (hex)' : 'payload'), el('pre', '', binary ? text : prettyPayload(text)))
        row.append(body)
      }
      return row
    })
    if (!rows.length) rows.push(el('div', 'tap-empty', 'Waiting for messages…'))
    this.list.replaceChildren(...rows)
  }
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, cls: string, text?: string): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag)
  if (cls) node.className = cls
  if (text !== undefined) node.textContent = text
  return node
}

function button(label: string, onClick: () => void): HTMLButtonElement {
  const b = el('button', 'btn', label)
  b.type = 'button'
  b.onclick = onClick
  return b
}
