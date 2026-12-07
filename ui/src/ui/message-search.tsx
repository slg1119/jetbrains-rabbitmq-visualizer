// Fetched messages: a text or /regex/ filter, "N of M match", the message cards and a JSON export.
import { atom, read, update, files, Stack, Row, Text, Button, Input, Card, KeyValue, CodeView } from 'orca'
import { prettyPayload, type PeekResult } from '../actions'
import { messageMatcher, exportMessages, safeFileName } from '../message-tools'
import { run, StatusLine, isBusy } from './common'

/** Keeps a render of the cards well under Orca's per-render data cap. */
const DISPLAY_BUDGET = 256 * 1024
/** Cards drawn at once; the rest are still filtered and exported. */
export const MAX_CARDS = 100

const filters = atom<Record<string, string>>('messageFilters', {})

function MessageCard({ index, m, budget }: { index: number; m: PeekResult['messages'][number]; budget: number }) {
  const pretty = prettyPayload(m.payload, m.encoding)
  const code = pretty.code.length > budget ? pretty.code.slice(0, budget) : pretty.code
  return <Card title={`Message ${index + 1}`}>
    <Stack gap="xs">
      <KeyValue items={[
        { label: 'Exchange', value: m.exchange || '(AMQP default)' },
        { label: 'Routing key', value: m.routingKey, code: true },
        { label: 'Redelivered', value: m.redelivered ? 'Yes' : 'No' },
        { label: 'Properties', value: JSON.stringify(m.properties), code: true },
        { label: 'Payload', value: `${m.bytes} bytes${m.payloadTruncated ? ' (truncated)' : ''}` },
        { label: 'Encoding', value: m.encoding }
      ]}/>
      {code ? <CodeView label={`Message ${index + 1} payload`} code={code} language={pretty.json ? 'json' : undefined} wrap maxHeight="md"/> : <Text muted size="xs">(empty payload)</Text>}
      {m.payloadTruncated ? <Text muted size="xs">Payload truncated to fit one answer; the message is {m.bytes} bytes.</Text> : null}
      {code.length < pretty.code.length ? <Text muted size="xs">Showing the first {code.length} characters.</Text> : null}
    </Stack>
  </Card>
}

/** The cards of one Get messages result, filtered, with export. `target` keys the filter. */
export function MessageResults({ target, vhost, queue, result }: { target: string; vhost: string; queue: string; result: PeekResult }) {
  const query = read(filters)[target] ?? ''
  const matcher = messageMatcher(query)
  const indexed = result.messages.map((m, i) => ({ m, i }))
  const matching = matcher.active ? indexed.filter(x => matcher.test(x.m)) : indexed
  const shown = matching.slice(0, MAX_CARDS)
  const budget = Math.floor(DISPLAY_BUDGET / Math.max(1, shown.length))
  const exportId = 'export:' + target
  const doExport = () => run(exportId, async () => {
    const data = exportMessages(vhost, queue, matching.map(x => x.m), matcher.active ? query : '', Date.now())
    return files.saveAs({ suggestedName: `${safeFileName(queue)}-messages.json`, mimeType: 'application/json', data })
  }, r => r.status === 'saved'
    ? { tone: 'success', text: `Exported ${matching.length} message${matching.length === 1 ? '' : 's'}.` }
    : { tone: 'warning', text: 'Export cancelled.' })
  return <Stack gap="sm">
    <Input label="Filter messages" type="search" placeholder="text, or /regex/i" value={query} invalid={!!matcher.error}
      onChange={v => update(filters, all => ({ ...all, [target]: v }))}/>
    {matcher.error ? <Text tone="danger" size="xs">{matcher.error}</Text> : null}
    <Row justify="between" wrap gap="sm">
      <Text muted size="xs">{matcher.active ? `${matching.length} of ${result.messages.length} match` : `${result.messages.length} message${result.messages.length === 1 ? '' : 's'}`}</Text>
      <Button size="sm" variant="outline" icon="download" disabled={!matching.length || isBusy(exportId)} onPress={doExport}>Export JSON</Button>
    </Row>
    <StatusLine id={exportId}/>
    {shown.map(x => <MessageCard key={String(x.i)} index={x.i} m={x.m} budget={budget}/>)}
    {matching.length > shown.length ? <Text muted size="xs">Showing the first {shown.length} of {matching.length}; Export JSON saves all of them.</Text> : null}
  </Stack>
}
