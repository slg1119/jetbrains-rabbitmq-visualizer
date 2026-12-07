// Overview tab: watched queues, totals, trends, alerts, nodes and top queues.
import { Stack, Row, Grid, Box, Heading, Text, Badge, Callout, Progress, Skeleton } from 'orca'
import { formatCompact, formatRate, formatBytes, formatInt, type Snapshot } from '../model'
import { WatchedQueues } from './watchlist'
import { Trends } from './trends'

export function Overview({ snapshot: s }: { snapshot: Snapshot }) {
  if (s.status === 'idle') return <Skeleton shape="block" label="Loading metrics"/>
  const total = s.totals
  const top = s.queues.filter(q => q.messages > 0).slice(0, 5)
  return <Stack gap="md">
    <WatchedQueues snapshot={s}/>
    <Grid columns={3} gap="xs">
      {[['Messages', formatCompact(total.messages)], ['Ready', formatCompact(total.ready)], ['Unacked', formatCompact(total.unacked)], ['In/s', formatRate(total.publishRate)], ['Out/s', formatRate(total.deliverRate)], ['Consumers', formatCompact(total.consumers)]].map(([label, value]) =>
        <Box border radius="sm" padding="sm" gap="xs"><Text muted size="xs">{label}</Text><Text weight="semibold">{value}</Text></Box>)}
    </Grid>
    {s.status !== 'error' && s.level !== 'ok' ? <Callout tone={s.level} title="Alerts">{s.reasons.map(reason => <Text>{reason}</Text>)}</Callout> : null}
    <Trends snapshot={s}/>
    <Heading level={2}>Nodes</Heading>
    {s.nodes.map(n => <Stack gap="xs"><Text weight="medium" truncate>{n.name}</Text><Progress label={'Memory ' + formatBytes(n.memUsed) + ' / ' + formatBytes(n.memLimit)} value={n.memLimit ? Math.min(100, n.memUsed / n.memLimit * 100) : 0}/><Text muted size="xs">Disk free: {formatBytes(n.diskFree)}</Text>{!n.running || n.memAlarm || n.diskAlarm ? <Text tone="danger">{[!n.running && 'Not running', n.memAlarm && 'Memory alarm', n.diskAlarm && 'Disk alarm'].filter(Boolean).join(' · ')}</Text> : null}</Stack>)}
    <Heading level={2}>Top queues</Heading>
    {top.length === 0 ? <Text muted>No non-empty queues.</Text> : top.map(q => <Stack gap="xs"><Row justify="between"><Text truncate>{q.name}</Text>{q.isDlq ? <Badge tone="warning">DLQ</Badge> : null}<Text size="xs">{formatInt(q.messages)}</Text></Row><Progress label={q.name} labelHidden value={q.messages / top[0].messages * 100}/></Stack>)}
  </Stack>
}
