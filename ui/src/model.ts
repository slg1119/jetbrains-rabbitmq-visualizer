import type { SqsQueueInfo } from './protocol-sqs'
// Pure data model shared by the worker (src/worker.ts) and the panel (src/panel.tsx).
// No runtime imports: both Node and the panel runtime load this file as-is. Watchlist logic lives in
// src/watch.ts, trend history in src/history.ts and notification rules in src/notify.ts.

import type { BrokerKind, Capabilities } from './broker/provider'

export type Level = 'ok' | 'warning' | 'danger'
export type ThresholdMetric = 'messages' | 'ready' | 'unacked'

export type Config = {
  url: string
  amqpPort?: number
  username: string
  vhost: string
  queueFilter: string
  dlqPattern: string
  pollSeconds: number
  metric: ThresholdMetric
  warnAt: number
  dangerAt: number
  warnOnDlq: boolean
  warnOnStalled: boolean
  notifyLevel: boolean
  notifyDlq: boolean
  notifyWatch: boolean
}

export const DEFAULT_CONFIG: Config = {
  url: 'http://localhost:15672',
  username: 'guest',
  vhost: '',
  queueFilter: '',
  dlqPattern: '(\\.dlq|\\.dead|[-_.]dlx|[-_]dlq)$',
  pollSeconds: 5,
  metric: 'messages',
  warnAt: 1000,
  dangerAt: 10000,
  warnOnDlq: true,
  warnOnStalled: false,
  notifyLevel: true,
  notifyDlq: true,
  notifyWatch: true
}

export type QueueRow = {
  key: string
  name: string
  vhost: string
  messages: number
  ready: number
  unacked: number
  consumers: number
  state: string
  publishRate: number
  deliverRate: number
  isDlq: boolean
  /** SQS: messages not yet visible because of a delay. */
  delayed?: number
  /** True when the broker cannot count consumers (SQS): never counted as stalled, shown as "—". */
  consumersUnknown?: boolean
  /** SQS queue settings, absent for RabbitMQ. */
  sqs?: SqsQueueInfo
}

export type NodeRow = {
  name: string
  uptimeMs?: number
  running: boolean
  memUsed: number
  memLimit: number
  memAlarm: boolean
  diskFree: number
  diskFreeLimit: number
  diskAlarm: boolean
}

export type Totals = {
  messages: number
  ready: number
  unacked: number
  publishRate: number
  deliverRate: number
  consumers: number
}

export type HistoryPoint = { at: number; messages: number; ready: number; unacked: number }

/** One pinned queue, as the panel stores it under the `watchlist` storage key. */
export type WatchEntry = { vhost: string; name: string; warnAt?: number; dangerAt?: number }

export type WatchedQueue = WatchEntry & {
  key: string
  /** null when the queue does not exist (or is outside the vhost setting). */
  row: QueueRow | null
  /** The row's threshold-metric value, null when missing. */
  value: number | null
  level: Level
  reasons: string[]
  /** Recent threshold-metric values, oldest first, at most 30. */
  spark: number[]
}

export type TrendMetric = 'messages' | 'ready' | 'unacked' | 'publishRate' | 'deliverRate'
export const TREND_METRICS: readonly TrendMetric[] = ['messages', 'ready', 'unacked', 'publishRate', 'deliverRate']
export type TrendRangeId = '5m' | '1h' | '24h'
export const TREND_RANGES: Record<TrendRangeId, number> = { '5m': 5 * 60_000, '1h': 3_600_000, '24h': 86_400_000 }
export type TrendPoint = { at: number; messages: number; ready: number; unacked: number; publishRate: number; deliverRate: number; consumers: number }
export type TrendSeries = { values: number[]; min: number; max: number; first: number; current: number }
export type TrendRange = { from: number; to: number; points: number; series: Record<TrendMetric, TrendSeries> }
export type Trends = Record<TrendRangeId, TrendRange>

export type Snapshot = {
  status: 'idle' | 'ok' | 'error'
  error: string | null
  url: string
  fetchedAt: number
  cluster: string | null
  version: string | null
  totals: Totals
  objects: { queues: number; connections: number; channels: number; exchanges: number }
  nodes: NodeRow[]
  /** Largest queues first, at most MAX_QUEUES. */
  queues: QueueRow[]
  queueCount: number
  dlq: { queues: number; messages: number }
  /** Queues holding messages with no consumer (DLQs excluded). */
  stalled: { queues: number; messages: number }
  level: Level
  reasons: string[]
  history: HistoryPoint[]
  /** The threshold metric (watched values and per-queue thresholds use it). */
  metric: ThresholdMetric
  /** Effective broker thresholds, for per-queue overview badges. */
  thresholds?: { warnAt: number; dangerAt: number }
  /** Pinned queues in watchlist order, found even outside the top MAX_QUEUES. */
  watched: WatchedQueue[]
  /** Bucketed series per range from the persisted history; null until the worker has some. */
  trends: Trends | null
  /** The broker profile this snapshot was taken with (src/profiles.ts); never holds a password. */
  profile?: SnapshotProfile
  broker?: BrokerKind
  capabilities?: Capabilities
}

/** Profile summary the worker adds to each snapshot: the one in use, and any detected from .env. */
export type SnapshotProfile = {
  id: string
  name: string
  kind: 'default' | 'saved' | 'workspace'
  /** Effective URL (credentials masked), user and vhost. */
  url: string
  username: string
  vhost: string
  readOnly: boolean
  /** The user pinned the chosen profile, so a detected workspace profile is not activated. */
  pinned: boolean
  detected: { id: string; name: string; url: string; username: string; vhost: string; workspace: string; files: string[]; source: string } | null
}

export const MAX_QUEUES = 300
export const MAX_HISTORY = 60

export const EMPTY_TOTALS: Totals = {
  messages: 0,
  ready: 0,
  unacked: 0,
  publishRate: 0,
  deliverRate: 0,
  consumers: 0
}

export function emptySnapshot(url: string): Snapshot {
  return {
    status: 'idle',
    error: null,
    url,
    fetchedAt: 0,
    cluster: null,
    version: null,
    totals: { ...EMPTY_TOTALS },
    objects: { queues: 0, connections: 0, channels: 0, exchanges: 0 },
    nodes: [],
    queues: [],
    queueCount: 0,
    dlq: { queues: 0, messages: 0 },
    stalled: { queues: 0, messages: 0 },
    level: 'ok',
    reasons: [],
    history: [],
    metric: DEFAULT_CONFIG.metric,
    watched: [],
    trends: null
  }
}

// ---------------------------------------------------------------------------
// Raw Management API shapes (only the fields we read).

type Rate = { rate?: number }
export type RawQueue = {
  name?: string
  vhost?: string
  messages?: number
  messages_ready?: number
  messages_unacknowledged?: number
  consumers?: number
  state?: string
  arguments?: Record<string, unknown>
  message_stats?: { publish_details?: Rate; deliver_get_details?: Rate }
  /** SQS only (set by src/sqs/provider.ts). */
  messages_delayed?: number
  sqs?: SqsQueueInfo
}
export type RawNode = {
  name?: string
  uptime?: number
  running?: boolean
  mem_used?: number
  mem_limit?: number
  mem_alarm?: boolean
  disk_free?: number
  disk_free_limit?: number
  disk_free_alarm?: boolean
}
export type RawOverview = {
  cluster_name?: string
  rabbitmq_version?: string
  object_totals?: { queues?: number; connections?: number; channels?: number; exchanges?: number }
}

const num = (value: unknown): number =>
  typeof value === 'number' && Number.isFinite(value) ? value : 0

function safeRegExp(source: string): RegExp | null {
  if (!source.trim()) return null
  try {
    return new RegExp(source, 'i')
  } catch {
    return null
  }
}

/**
 * Normalizes raw queues into rows. `filtered` applies the vhost and queue-regex settings (the
 * dashboard); the watchlist passes false so a pinned queue is found whatever the filters say.
 */
export function buildRows(queues: RawQueue[], config: Config, filtered = true): QueueRow[] {
  const filter = filtered ? safeRegExp(config.queueFilter) : null
  const dlqPattern = safeRegExp(config.dlqPattern)
  // A queue some other queue dead-letters into is a DLQ whatever its name. The routing key names
  // a queue only through the default exchange; through a named DLX it is just a key (often the
  // source queue's own name), so those targets are left to the name pattern.
  const deadLetterTargets = new Set<string>()
  for (const q of queues) {
    const target = q.arguments?.['x-dead-letter-routing-key']
    const dlx = q.arguments?.['x-dead-letter-exchange']
    if (typeof target !== 'string' || !target || target === q.name) continue
    if (dlx !== undefined && dlx !== '') continue
    deadLetterTargets.add(`${q.vhost ?? '/'}|${target}`)
  }

  const rows: QueueRow[] = []
  for (const q of queues) {
    const name = q.name ?? ''
    const vhost = q.vhost ?? '/'
    if (filtered && config.vhost && vhost !== config.vhost) continue
    if (filter && !filter.test(name)) continue
    rows.push({
      key: `${vhost}|${name}`,
      name,
      vhost,
      messages: num(q.messages),
      ready: num(q.messages_ready),
      unacked: num(q.messages_unacknowledged),
      consumers: num(q.consumers),
      state: q.state ?? 'unknown',
      publishRate: num(q.message_stats?.publish_details?.rate),
      deliverRate: num(q.message_stats?.deliver_get_details?.rate),
      isDlq: deadLetterTargets.has(`${vhost}|${name}`) || (dlqPattern?.test(name) ?? false),
      ...(q.sqs ? { delayed: num(q.messages_delayed), consumersUnknown: true, sqs: q.sqs } : {})
    })
  }
  return rows
}

/** Turns the three Management API answers into one snapshot, applying filters and thresholds. */
export function summarize(
  raw: { overview: RawOverview; queues: RawQueue[]; nodes: RawNode[] },
  config: Config,
  previous: HistoryPoint[],
  now: number
): Snapshot {
  const rows = buildRows(raw.queues, config)
  const totals: Totals = { ...EMPTY_TOTALS }
  const dlq = { queues: 0, messages: 0 }
  const stalled = { queues: 0, messages: 0 }
  for (const row of rows) {
    totals.messages += row.messages
    totals.ready += row.ready
    totals.unacked += row.unacked
    totals.publishRate += row.publishRate
    totals.deliverRate += row.deliverRate
    totals.consumers += row.consumers
    if (row.isDlq) {
      if (row.messages > 0) {
        dlq.queues += 1
        dlq.messages += row.messages
      }
    } else if (row.messages > 0 && row.consumers === 0 && !row.consumersUnknown) {
      stalled.queues += 1
      stalled.messages += row.messages
    }
  }
  rows.sort((a, b) => b.messages - a.messages || a.name.localeCompare(b.name))

  const nodes: NodeRow[] = raw.nodes.map((n) => ({
    name: n.name ?? 'unknown',
    ...(typeof n.uptime === 'number' && Number.isFinite(n.uptime) ? { uptimeMs: n.uptime } : {}),
    running: n.running !== false,
    memUsed: num(n.mem_used),
    memLimit: num(n.mem_limit),
    memAlarm: n.mem_alarm === true,
    diskFree: num(n.disk_free),
    diskFreeLimit: num(n.disk_free_limit),
    diskAlarm: n.disk_free_alarm === true
  }))

  const history = [
    ...previous,
    { at: now, messages: totals.messages, ready: totals.ready, unacked: totals.unacked }
  ].slice(-MAX_HISTORY)

  const { level, reasons } = evaluate({ totals, nodes, dlq, stalled }, config)
  const o = raw.overview.object_totals ?? {}
  return {
    status: 'ok',
    error: null,
    url: config.url,
    fetchedAt: now,
    cluster: raw.overview.cluster_name ?? null,
    version: raw.overview.rabbitmq_version ?? null,
    totals,
    objects: {
      queues: num(o.queues),
      connections: num(o.connections),
      channels: num(o.channels),
      exchanges: num(o.exchanges)
    },
    nodes,
    queues: rows.slice(0, MAX_QUEUES),
    queueCount: rows.length,
    dlq,
    stalled,
    level,
    reasons,
    history,
    metric: config.metric,
    thresholds: { warnAt: config.warnAt, dangerAt: config.dangerAt },
    watched: [],
    trends: null
  }
}

export const RANK: Record<Level, number> = { ok: 0, warning: 1, danger: 2 }

export function evaluate(
  s: Pick<Snapshot, 'totals' | 'nodes' | 'dlq' | 'stalled'>,
  config: Config
): { level: Level; reasons: string[] } {
  let level: Level = 'ok'
  const reasons: string[] = []
  const raise = (to: Level, reason: string) => {
    if (RANK[to] > RANK[level]) level = to
    reasons.push(reason)
  }
  for (const n of s.nodes) {
    if (!n.running) raise('danger', `Node ${n.name} is not running`)
    if (n.memAlarm) raise('danger', `Memory alarm on ${n.name}`)
    if (n.diskAlarm) raise('danger', `Disk alarm on ${n.name}`)
  }
  const value = s.totals[config.metric]
  const label = METRIC_LABEL[config.metric]
  if (config.dangerAt > 0 && value >= config.dangerAt) {
    raise('danger', `${label} ${formatInt(value)} ≥ ${formatInt(config.dangerAt)}`)
  } else if (config.warnAt > 0 && value >= config.warnAt) {
    raise('warning', `${label} ${formatInt(value)} ≥ ${formatInt(config.warnAt)}`)
  }
  if (config.warnOnDlq && s.dlq.messages > 0) {
    raise('warning', `${formatInt(s.dlq.messages)} messages in ${plural(s.dlq.queues, 'DLQ')}`)
  }
  if (config.warnOnStalled && s.stalled.queues > 0) {
    raise(
      'warning',
      `${plural(s.stalled.queues, 'queue')} with no consumer hold ${formatInt(s.stalled.messages)} messages`
    )
  }
  return { level, reasons }
}

export function errorSnapshot(
  previous: Snapshot,
  url: string,
  error: string,
  now: number
): Snapshot {
  return {
    ...previous,
    status: 'error',
    error,
    url,
    fetchedAt: now,
    level: 'danger',
    reasons: [error]
  }
}

// ---------------------------------------------------------------------------
// Formatting

export const METRIC_LABEL: Record<ThresholdMetric, string> = {
  messages: 'Messages',
  ready: 'Ready',
  unacked: 'Unacked'
}

export function plural(n: number, word: string): string {
  return `${formatInt(n)} ${word}${n === 1 ? '' : 's'}`
}

export function formatInt(n: number): string {
  return Math.round(n).toLocaleString('en-US')
}

/** 950 → "950", 1508 → "1.5k", 11319 → "11.3k", 2_400_000 → "2.4M". */
export function formatCompact(n: number): string {
  const abs = Math.abs(n)
  const fmt = (v: number, suffix: string) =>
    `${v >= 100 ? Math.round(v) : Number(v.toFixed(1))}${suffix}`
  if (abs >= 1e9) return fmt(n / 1e9, 'B')
  if (abs >= 1e6) return fmt(n / 1e6, 'M')
  if (abs >= 1e3) return fmt(n / 1e3, 'k')
  return formatInt(n)
}

export function formatRate(n: number): string {
  if (n === 0) return '0/s'
  if (n < 10) return `${Number(n.toFixed(1))}/s`
  return `${formatCompact(n)}/s`
}

export function formatBytes(n: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let v = n
  let i = 0
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024
    i += 1
  }
  return `${i === 0 ? v : v.toFixed(1)} ${units[i]}`
}

const BARS = '▁▂▃▄▅▆▇█'

/** Unicode sparkline of the values, scaled between their min and max. */
export function sparkline(values: number[]): string {
  if (values.length === 0) return ''
  const min = Math.min(...values)
  const max = Math.max(...values)
  const span = max - min
  return values
    .map((v) => BARS[span === 0 ? 0 : Math.round(((v - min) / span) * (BARS.length - 1))])
    .join('')
}

export function hostOf(url: string): string {
  try {
    return new URL(url).host
  } catch {
    return url
  }
}

// ---------------------------------------------------------------------------
// Status bar

export type StatusBarState = {
  text: string
  icon: 'layers' | 'error' | 'warning' | 'refresh'
  tone: 'neutral' | 'success' | 'warning' | 'danger'
  tooltip: string
}

export function statusBarState(s: Snapshot): StatusBarState {
  if (s.status === 'idle') {
    return {
      text: 'RabbitMQ…',
      icon: 'refresh',
      tone: 'neutral',
      tooltip: `Connecting to ${hostOf(s.url)}`.slice(0, 256)
    }
  }
  if (s.status === 'error') {
    return {
      text: 'RabbitMQ down',
      icon: 'error',
      tone: 'danger',
      tooltip: `RabbitMQ ${hostOf(s.url)}\n${s.error ?? 'unreachable'}\nClick to open the RabbitMQ panel`.slice(0, 256)
    }
  }
  const dlqPart = s.dlq.messages > 0 ? `DLQ ${formatCompact(s.dlq.messages)}` : null
  let text: string
  if (s.watched.length > 0) {
    text = watchedText(s.watched, dlqPart)
  } else {
    const parts = [`${formatCompact(s.totals.messages)} msgs`]
    if (s.totals.publishRate > 0 || s.totals.deliverRate > 0) {
      parts.push(`↑${formatRate(s.totals.publishRate)} ↓${formatRate(s.totals.deliverRate)}`)
    }
    if (dlqPart) parts.push(dlqPart)
    text = parts.join(' · ')
  }

  const top = s.queues
    .filter((q) => q.messages > 0)
    .slice(0, 5)
    .map((q) => `  ${q.name}  ${formatInt(q.messages)}`)
  const watched = s.watched.map((w) =>
    w.row
      ? `  ${w.name}  R ${formatCompact(w.row.ready)} · U ${formatCompact(w.row.unacked)} · C ${w.row.consumers}`
      : `  ${w.name}  missing`
  )
  const lines = [
    ...(watched.length ? ['Watched:', ...watched] : []),
    `RabbitMQ ${s.cluster ?? ''}${s.version ? ` (${s.version})` : ''} · ${hostOf(s.url)}`,
    `Messages ${formatInt(s.totals.messages)} — ready ${formatInt(s.totals.ready)}, unacked ${formatInt(s.totals.unacked)}`,
    `In ${formatRate(s.totals.publishRate)} · Out ${formatRate(s.totals.deliverRate)}`,
    `${plural(s.queueCount, 'queue')} · ${plural(s.totals.consumers, 'consumer')} · ${plural(s.objects.connections, 'connection')}`,
    ...s.reasons.map((r) => `⚠ ${r}`),
    ...(top.length ? ['Top queues:', ...top] : []),
    'Click to open the RabbitMQ panel'
  ]
  return {
    text,
    icon: s.level === 'ok' ? 'layers' : 'warning',
    tone: s.level === 'danger' ? 'danger' : s.level === 'warning' ? 'warning' : 'success',
    tooltip: lines.join('\n').slice(0, 256)
  }
}

/** Longest status bar text the watchlist variant aims for. */
export const STATUS_TEXT_MAX = 48

function shortName(name: string, max = 22): string {
  return name.length <= max ? name : `${name.slice(0, max - 1)}…`
}

/** `orders 120 · payments 3 · DLQ 1.5k`, dropping trailing queues into "+N more" past STATUS_TEXT_MAX. */
export function watchedText(watched: WatchedQueue[], dlqPart: string | null): string {
  const items = watched.map((w) => `${shortName(w.name)} ${w.value === null ? '—' : formatCompact(w.value)}`)
  for (let shown = items.length; shown >= 1; shown--) {
    const parts = items.slice(0, shown)
    if (shown < items.length) parts.push(`+${items.length - shown} more`)
    if (dlqPart) parts.push(dlqPart)
    const text = parts.join(' · ')
    if (text.length <= STATUS_TEXT_MAX) return text
  }
  const rest = items.length > 1 ? ` · +${items.length - 1} more` : ''
  return `${shortName(watched[0].name, Math.max(8, STATUS_TEXT_MAX - rest.length - 8))} ${items[0].split(' ').pop()}${rest}`
}
