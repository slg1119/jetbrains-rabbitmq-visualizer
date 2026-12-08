import { Text } from 'orca'
import { formatRate } from '../model'
import { AreaChart, KitBox } from './kit'
import type { QueueSample } from './overview-model'

export function QueueRates({ samples, publishRate, deliverRate }: { samples: QueueSample[]; publishRate: number; deliverRate: number }) {
  const span = Math.max(0, (samples.at(-1)?.t ?? 0) - (samples[0]?.t ?? 0))
  const duration = span < 60000 ? Math.round(span / 1000) + ' s' : Math.round(span / 60000) + ' min'
  const incoming = samples.map(s => s.publishRate)
  const outgoing = samples.map(s => s.deliverRate)
  return <KitBox className="d-detail-rates" gap="xs">
    <KitBox className="f1-rates-header" direction="row" align="center" gap="sm"><Text weight="semibold">Rates</Text>{samples.length>1 && <Text muted size="xs">last {duration}</Text>}</KitBox>
    <KitBox className="f1-rate-legend f1-queue-rate-legend" direction="row" align="center" wrap gap="lg">
      <KitBox className="d-chart-legend d-chart-tone-accent" direction="row" align="center" gap="xs"><Text muted size="xs">In</Text><Text weight="semibold">{formatRate(publishRate)}</Text><Text muted size="xs">peak {samples.length ? formatRate(Math.max(...incoming)) : '—'}</Text></KitBox>
      <KitBox className="d-chart-legend d-chart-tone-neutral" direction="row" align="center" gap="xs"><Text muted size="xs">Out</Text><Text weight="semibold">{formatRate(deliverRate)}</Text><Text muted size="xs">peak {samples.length ? formatRate(Math.max(...outgoing)) : '—'}</Text></KitBox>
    </KitBox>
    {samples.length < 2 ? <Text size="xs" muted>Collecting samples…</Text> :
      <AreaChart endpoint height={64} yAxis showLegend={false} axis={[duration + " ago", "now"]} series={[
        { label: 'In', values: incoming, tone: 'accent' },
        { label: 'Out', values: outgoing, tone: 'neutral' }
      ]}/>}
  </KitBox>
}
