import { DEFAULT_CONFIG, formatInt, plural, METRIC_LABEL, type Snapshot, type HistoryPoint, type QueueRow } from '../model'
import type { KitTone } from './kit'
import { estimateDrain, formatDrain, type DrainSample } from '../drain-model'

export type HeroSummary = { status: string; tone: KitTone; headline: string; detail: string }
export function heroSummary(s: Snapshot, history: readonly HistoryPoint[] = s.history): HeroSummary {
  const recent = history.filter(p => p.at >= s.fetchedAt - 3_600_000 && p.at <= s.fetchedAt)
  const hour = s.trends?.['1h']
  const first = hour && hour.points > 1 ? hour.series.messages.first : recent[0]?.messages
  const delta = first == null ? 0 : s.totals.messages - first
  const waiting = `${formatInt(s.totals.messages)} messages waiting`
  const headline = waiting + (delta ? `, ${delta > 0 ? 'up' : 'down'} ${formatInt(Math.abs(delta))}` : '')
  const t = s.totals
  // SQS without CloudWatch rates has no publish or deliver rate, so there is no pace to compare.
  const ratesKnown = s.broker !== 'sqs' || !!s.capabilities?.cloudwatchRates
  const dead = s.dlq.messages ? `${formatInt(s.dlq.messages)} sit in dead-letter queues.` : ''
  const pace = t.deliverRate >= t.publishRate ? 'Consumers keep pace' : 'Incoming messages exceed deliveries'
  const detail = ratesKnown ? `${pace}${dead ? `, but ${dead}` : '.'}` : dead || 'No messages in dead-letter queues.'
  if (s.level === 'danger') {
    const critical = s.reasons.find(r => /^Node |^Memory alarm|^Disk alarm/.test(r)) ?? s.watched.find(w => w.level === 'danger')?.reasons[0] ?? s.reasons[0]
    return { status: s.status === 'error' ? 'Connection failed' : 'Critical', tone: 'danger', headline: critical ?? headline, detail: critical ? waiting + '. ' + detail : detail }
  }
  if (s.level === 'warning') return { status: delta > 0 ? 'Backlog growing' : 'Needs attention', tone: 'warning', headline, detail: s.dlq.messages ? detail : s.reasons[0] ?? detail }
  return { status: 'All quiet', tone: 'success', headline: waiting, detail }
}

export type QueueAction = { label: string; kind: 'redrive' | 'open' | 'peek'; vhost: string; queue: string }
export type AttentionItem = { tone: KitTone; title: string; detail: string; action: QueueAction }
export function queueThreshold(s: Snapshot, q: QueueRow) {
  const watched = s.watched.find(w => w.key === q.key)
  const value = q[s.metric]
  const danger = watched?.dangerAt ?? s.thresholds?.dangerAt ?? DEFAULT_CONFIG.dangerAt
  const warn = watched?.warnAt ?? s.thresholds?.warnAt ?? DEFAULT_CONFIG.warnAt
  return danger > 0 && value >= danger ? danger : warn > 0 && value >= warn ? warn : null
}
export function attentionItems(s: Snapshot): AttentionItem[] {
  if (s.status !== 'ok' || s.level === 'ok') return []
  const rows = [...s.queues].sort((a,b) => b.messages - a.messages)
  const dlqs = rows.filter(q => q.isDlq && q.messages > 0)
  const result: AttentionItem[] = []
  const action = (q: QueueRow, kind: QueueAction['kind'], label: string): QueueAction => ({ kind, label, vhost: q.vhost, queue: q.name })
  if (dlqs.length && s.reasons.some(r => /messages in .*DLQ/.test(r))) {
    result.push({ tone: 'danger', title: `${formatInt(s.dlq.messages)} dead letters`, detail: `in ${s.dlq.queues} DLQ${s.dlq.queues === 1 ? '' : 's'}`, action: action(dlqs[0], 'redrive', 'Redrive') })
  }
  for (const q of rows) {
    if (q.isDlq) continue
    const threshold = queueThreshold(s, q)
    const watched = s.watched.find(w => w.key === q.key)
    if (threshold != null) result.push({ tone: watched?.level === 'danger' || threshold === (watched?.dangerAt ?? s.thresholds?.dangerAt ?? DEFAULT_CONFIG.dangerAt) ? 'danger' : 'warning', title: `${q.name} at ${formatInt(q[s.metric])}`, detail: `${METRIC_LABEL[s.metric]} threshold ${formatInt(threshold)} · ${plural(q.consumers,'consumer')}`, action: action(q, 'open', 'Open') })
    else if (!q.consumers && q.messages && s.reasons.some(r => /with no consumer/.test(r))) result.push({ tone: 'warning', title: `${q.name} has no consumers`, detail: `${formatInt(q.messages)} messages waiting`, action: action(q, 'open', 'Open') })
  }
  const totalReason = s.reasons.find(r => r.startsWith(METRIC_LABEL[s.metric] + ' ') && r.includes(' ≥ '))
  const largest = rows.find(q => !q.isDlq)
  if (totalReason && largest && !result.some(a => a.action.kind === 'open')) {
    result.push({ tone: s.level === 'danger' ? 'danger' : 'warning', title: totalReason, detail: `Largest queue: ${largest.name}`, action: action(largest, 'open', 'Open') })
  }
  // Watched queues can be outside the top 300.
  for (const w of s.watched) if (w.level !== 'ok' && w.row && !rows.some(q => q.key === w.key)) {
    result.push({ tone: w.level, title: w.name, detail: w.reasons[0] ?? 'Threshold exceeded', action: action(w.row, 'open', 'Open') })
  }
  if (dlqs.length && s.reasons.some(r => /messages in .*DLQ/.test(r))) for (const q of dlqs) {
    result.push({ tone: 'warning', title: `${q.name} holds ${formatInt(q.messages)}`, detail: `vhost ${q.vhost} · dead-letter queue`, action: action(q, 'peek', 'Peek') })
  }
  return result
}

export type QueueSample = DrainSample & { messages: number }
export type QueueHistory = { profile: string; at: number; queues: Record<string, QueueSample[]> }
export function drainText(samples: readonly QueueSample[], now: number): string {
  const estimate = estimateDrain(samples, now)
  return estimate.kind === 'steady' || estimate.kind === 'unknown' ? '' : formatDrain(estimate)
}
export const emptyQueueHistory = (): QueueHistory => ({ profile: '', at: -1, queues: {} })
/** Keep only queues visible in the current snapshot, at most 60 samples apiece, and never mix brokers. */
export function appendQueueHistory(previous: QueueHistory, s: Snapshot): QueueHistory {
  if (s.status !== 'ok') return previous
  const profile = JSON.stringify([s.profile?.id ?? '', s.url])
  const old = previous.profile === profile ? previous : emptyQueueHistory()
  if (old.at >= s.fetchedAt) return old
  const queues: Record<string, QueueSample[]> = Object.fromEntries(s.queues.map(q => [q.key, [...(old.queues[q.key] ?? []), { t: s.fetchedAt, messages: q.messages, ready: q.ready, unacked: q.unacked, publishRate: q.publishRate, deliverRate: q.deliverRate }].slice(-60)]))
  return { profile, at: s.fetchedAt, queues }
}
