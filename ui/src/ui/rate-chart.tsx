import { Text } from 'orca'
import { formatRate } from '../model'
import { AreaChart, KitBox, SectionHeader } from './kit'
import type { QueueSample } from './overview-model'

export function QueueRates({ samples, publishRate, deliverRate }: { samples: QueueSample[]; publishRate: number; deliverRate: number }) {
  const span = Math.max(0, (samples.at(-1)?.t ?? 0) - (samples[0]?.t ?? 0))
  const duration = span < 60000 ? Math.round(span / 1000) + ' s' : Math.round(span / 60000) + ' min'
  const incoming = samples.map(s => s.publishRate)
  const outgoing = samples.map(s => s.deliverRate)
  return <KitBox className="d-detail-rates" gap="xs">
    <SectionHeader title="Rates" aside={samples.length ? 'last ' + duration : undefined}/>
    <KitBox direction="row" wrap gap="xs">
      <Text size="xs">in {formatRate(publishRate)} · out {formatRate(deliverRate)}</Text>
      <KitBox grow/>
      <Text size="xs" muted>peak in {samples.length ? formatRate(Math.max(...incoming)) : '—'} · peak out {samples.length ? formatRate(Math.max(...outgoing)) : '—'}</Text>
    </KitBox>
    {samples.length < 2 ? <Text size="xs" muted>Collecting samples…</Text> :
      <AreaChart height={52} series={[
        { label: 'In', values: incoming, tone: 'accent' },
        { label: 'Out', values: outgoing, tone: 'neutral' }
      ]}/>}
  </KitBox>
}
