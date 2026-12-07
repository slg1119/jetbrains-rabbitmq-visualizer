// "Trends" section of the Overview tab: sparklines from the worker's persisted history.
import { atom, read, set, Stack, Row, Heading, Text, Code, Select } from 'orca'
import { formatInt, formatRate, sparkline, TREND_METRICS, type Snapshot, type TrendMetric, type TrendRangeId } from '../model'

export const trendRange = atom<TrendRangeId>('trendRange', '1h', { persist: 'plugin' })

const RANGE_OPTIONS: { value: TrendRangeId; label: string }[] = [
  { value: '5m', label: 'Last 5 minutes' },
  { value: '1h', label: 'Last hour' },
  { value: '24h', label: 'Last 24 hours' }
]
const LABEL: Record<TrendMetric, string> = { messages: 'Messages', ready: 'Ready', unacked: 'Unacked', publishRate: 'Publish rate', deliverRate: 'Deliver rate' }
const isRate = (m: TrendMetric) => m === 'publishRate' || m === 'deliverRate'
const fmt = (m: TrendMetric, n: number) => isRate(m) ? formatRate(n) : formatInt(n)

/** "▲ +120" / "▼ −3" / "± 0" against the range's first point. */
export function deltaText(m: TrendMetric, delta: number): string {
  const flat = isRate(m) ? Math.abs(delta) < 0.05 : Math.round(delta) === 0
  if (flat) return '± 0'
  const body = fmt(m, Math.abs(delta))
  return delta > 0 ? `▲ +${body}` : `▼ −${body}`
}

export function Trends({ snapshot: s }: { snapshot: Snapshot }) {
  const id = read(trendRange)
  const range = s.trends?.[id]
  const header = <Row justify="between" align="end" gap="xs">
    <Heading level={2}>Trends</Heading>
    <Select label="Trend range" labelHidden value={id} options={RANGE_OPTIONS} onChange={v => set(trendRange, v as TrendRangeId)}/>
  </Row>
  if (!range || range.points < 2) {
    // No persisted history yet: fall back to the snapshot's short in-memory message history.
    const history = s.history.map(p => p.messages)
    return <Stack gap="xs">
      {header}
      {history.length >= 2
        ? <Stack gap="xs"><Text size="xs" muted>Messages (recent polls)</Text><Code block>{sparkline(history)}</Code><Text muted size="xs">Min {formatInt(Math.min(...history))} · Max {formatInt(Math.max(...history))}</Text></Stack>
        : <Text muted size="xs">Collecting data; trends appear after a few refreshes.</Text>}
    </Stack>
  }
  return <Stack gap="sm">
    {header}
    {TREND_METRICS.map(m => {
      const series = range.series[m]
      const delta = series.current - series.first
      const text = deltaText(m, delta)
      // For backlog counts a rise is bad news; rates only show direction.
      const tone = isRate(m) || text === '± 0' ? undefined : delta > 0 ? 'warning' : 'success'
      return <Stack gap="xs">
        <Row justify="between" gap="xs">
          <Text size="xs" weight="medium">{LABEL[m]} {fmt(m, series.current)}</Text>
          <Text size="xs" tone={tone} muted={!tone}>{text}</Text>
        </Row>
        <Code block>{series.values.length >= 2 ? sparkline(series.values) : '—'}</Code>
        <Text muted size="xs">Min {fmt(m, series.min)} · Max {fmt(m, series.max)}</Text>
      </Stack>
    })}
    <Text muted size="xs">{formatInt(range.points)} samples in range</Text>
  </Stack>
}
