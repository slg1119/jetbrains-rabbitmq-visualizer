// Desktop notification rules: pure. The worker calls decide() after every poll with the state it
// returned last time, shows what comes back with notifications.show, and keeps the next state.
//
// - A condition must hold for CONFIRM_POLLS consecutive polls before it counts.
// - At most one notification per (kind, queue) per THROTTLE_MS.
// - The first poll after start only records a baseline.
import { formatInt, hostOf, plural, type Level, type Snapshot } from './model'

export const CONFIRM_POLLS = 2
export const THROTTLE_MS = 5 * 60_000

export type NotifyKind = 'danger' | 'recovered' | 'dlq' | 'consumers' | 'threshold'
export type Notification = { kind: NotifyKind; queue: string; title: string; body: string }
export type NotifyPrefs = { notifyLevel: boolean; notifyDlq: boolean; notifyWatch: boolean }

/** A value whose changes count only after CONFIRM_POLLS polls in a row. */
type Debounced<T> = { confirmed: T; candidate: T | null; count: number }

export type NotifyState = {
  started: boolean
  level: Debounced<Level> | null
  /** A confirmed danger has not yet been followed by a confirmed ok. */
  sinceDanger: boolean
  /** DLQ total last notified about (or the lowest seen since), and polls it has been exceeded. */
  dlq: { baseline: number; count: number } | null
  /** Per watched queue key: whether it has consumers, and its own threshold level. */
  watch: Record<string, { consumers: Debounced<boolean> | null; level: Debounced<Level> }>
  /** `${kind}|${queue}` → time of the last notification. */
  sent: Record<string, number>
}

export const initialNotifyState = (): NotifyState => ({ started: false, level: null, sinceDanger: false, dlq: null, watch: {}, sent: {} })

function step<T>(d: Debounced<T> | null, value: T): { next: Debounced<T>; change: { from: T; to: T } | null } {
  if (!d) return { next: { confirmed: value, candidate: null, count: 0 }, change: null }
  if (value === d.confirmed) return { next: { confirmed: value, candidate: null, count: 0 }, change: null }
  const count = value === d.candidate ? d.count + 1 : 1
  if (count >= CONFIRM_POLLS) return { next: { confirmed: value, candidate: null, count: 0 }, change: { from: d.confirmed, to: value } }
  return { next: { confirmed: d.confirmed, candidate: value, count }, change: null }
}

const RANK: Record<Level, number> = { ok: 0, warning: 1, danger: 2 }

export function decide(state: NotifyState, s: Snapshot, now: number, prefs: NotifyPrefs): { notifications: Notification[]; state: NotifyState } {
  if (s.status === 'idle') return { notifications: [], state }
  const first = !state.started
  const sent = { ...state.sent }
  const out: Notification[] = []
  /** Records and returns true when (kind, queue) is enabled, not first poll and not throttled. */
  const emit = (enabled: boolean, n: Notification): boolean => {
    if (!enabled || first) return false
    const key = `${n.kind}|${n.queue}`
    if (sent[key] !== undefined && now - sent[key] < THROTTLE_MS) return false
    sent[key] = now
    out.push(n)
    return true
  }

  // Overall level (an unreachable broker is danger too).
  const level = step(state.level, s.level)
  let sinceDanger = state.sinceDanger
  if (level.change) {
    if (level.change.to === 'danger') {
      sinceDanger = true
      emit(prefs.notifyLevel, { kind: 'danger', queue: '', title: s.status === 'error' ? 'RabbitMQ is down' : 'RabbitMQ critical', body: s.reasons.slice(0, 3).join('\n') || hostOf(s.url) })
    } else if (level.change.to === 'ok' && sinceDanger) {
      sinceDanger = false
      emit(prefs.notifyLevel, { kind: 'recovered', queue: '', title: 'RabbitMQ recovered', body: `All clear on ${hostOf(s.url)}` })
    }
  }

  let dlq = state.dlq
  let watch = state.watch
  if (s.status === 'ok') {
    // Dead letters: the total rose above the baseline for CONFIRM_POLLS polls in a row.
    const total = s.dlq.messages
    if (!dlq) dlq = { baseline: total, count: 0 }
    else if (total > dlq.baseline) {
      const count = dlq.count + 1
      dlq = { baseline: dlq.baseline, count }
      if (count >= CONFIRM_POLLS) {
        const shown = emit(prefs.notifyDlq, { kind: 'dlq', queue: '', title: 'RabbitMQ dead letters', body: `+${formatInt(total - dlq.baseline)} dead-lettered, ${formatInt(total)} in ${plural(s.dlq.queues, 'DLQ')}` })
        // Throttled: keep the old baseline so the rise is reported once the window passes.
        if (shown || !prefs.notifyDlq || first) dlq = { baseline: total, count: 0 }
      }
    } else dlq = { baseline: total, count: 0 }

    // Watched queues: consumers dropping to 0, and each queue's own threshold level rising.
    const nextWatch: NotifyState['watch'] = {}
    for (const w of s.watched) {
      const previous = watch[w.key]
      if (!w.row) {
        if (previous) nextWatch[w.key] = previous
        continue
      }
      // With a row, a watched queue's level comes from its own thresholds only.
      const consumers = step(previous?.consumers ?? null, w.row.consumers > 0)
      const lvl = step(previous?.level ?? null, w.level)
      nextWatch[w.key] = { consumers: consumers.next, level: lvl.next }
      if (consumers.change && consumers.change.to === false) {
        emit(prefs.notifyWatch, { kind: 'consumers', queue: w.key, title: `RabbitMQ: ${w.name} has no consumers`, body: `${formatInt(w.row.ready)} ready · vhost ${w.vhost}` })
      }
      if (lvl.change && RANK[lvl.change.to] > RANK[lvl.change.from]) {
        emit(prefs.notifyWatch, { kind: 'threshold', queue: w.key, title: `RabbitMQ: ${w.name} ${lvl.change.to === 'danger' ? 'critical' : 'warning'}`, body: w.reasons.join('\n') })
      }
    }
    watch = nextWatch
  }

  return { notifications: out, state: { started: true, level: level.next, sinceDanger, dlq, watch, sent } }
}
