// Fetched messages: a text or /regex/ filter, "N of M match", the message cards and a JSON export.
import { atom, read, update, files, Stack, Row, Text, Button, Input, CodeView } from 'orca'
import { prettyPayload, type PeekResult } from '../actions'
import { messageMatcher, exportMessages, safeFileName } from '../message-tools'
import type { SqsMessageInfo } from '../protocol-sqs'
import { Badge, KitBox, ListRow, SectionHeader } from './kit'
import { formatBytes } from '../model'
import { run, StatusLine, isBusy } from './common'
import { MessageOpen, MessageEditorStatus } from './message-open'

/** Keeps a render of the cards well under Orca's per-render data cap. */
const DISPLAY_BUDGET = 256 * 1024
/** Cards drawn at once; the rest are still filtered and exported. */
export const MAX_CARDS = 100

const filters = atom<Record<string, string>>('messageFilters', {})

export function sqsMessageInfo(message: PeekResult['messages'][number]): SqsMessageInfo | undefined {
  const info = message.properties.sqs
  if (info && typeof info === 'object' && 'receiveCount' in info && typeof info.receiveCount === 'number') return info as SqsMessageInfo
}

function MessageCard({ target, index, m, budget, advancedDetails, controls, sqs }: { target: string; sqs: boolean; index: number; m: PeekResult['messages'][number]; budget: number; advancedDetails:boolean; controls: import('orca').OrcaNode }) {
  const pretty = prettyPayload(m.payload, m.encoding)
  if(pretty.json) pretty.code=pretty.code.replace(/^( +)\{\n((?: +[^\n]+\n)+?)\1\}(,?)$/gm,(match,indent,body,suffix)=>{
    try {const value=JSON.parse('{'+body+'}'); if(Object.values(value).some(v=>v!==null&&typeof v==='object'))return match
      const inline=indent+'{ '+Object.entries(value).map(([k,v])=>JSON.stringify(k)+': '+JSON.stringify(v)).join(', ')+' }'+suffix
      return inline.length<=72?inline:match
    } catch{return match}
  })
  const code = pretty.code.length > budget ? pretty.code.slice(0, budget) : pretty.code
  const {headers,timestamp,...properties}=m.properties
  const headerEntries=headers && typeof headers==='object' && !Array.isArray(headers)?Object.entries(headers):[]
  const info = sqs ? sqsMessageInfo(m) : undefined
  if (sqs) delete properties.sqs
  const brokerDetails = sqs
    ? [['receive count', info?.receiveCount ?? '—'], ['sent', info?.sentAt == null ? '—' : new Date(info.sentAt).toLocaleString()]]
    : advancedDetails && m.exchange ? [['exchange', m.exchange]] : []
  const time=!sqs && typeof timestamp==='number'?new Date(timestamp<1e12?timestamp*1000:timestamp).toLocaleTimeString([], {hour12:false}): ''
  const entries = [...Object.entries(properties), ...headerEntries, ...brokerDetails]
  const copy = () => run('copy:' + target, () => navigator.clipboard.writeText(m.payload),
    () => ({ tone: 'success', text: `Copied message #${index + 1}.` }))
  return <KitBox className="d-message-card" gap="none">
    <KitBox className="d-message-head" direction="row" align="center" gap="sm" wrap>
      <Text weight="semibold">#{index+1}</Text>
      <KitBox className="d-mono" grow><Text muted>{sqs ? m.routingKey : (m.exchange || '(default)') + ' → ' + m.routingKey}</Text></KitBox>
      {!sqs && m.redelivered && <Badge tone="warning">redelivered</Badge>}
      <Text size="xs" muted>{formatBytes(m.bytes)}{time?' · '+time:''}</Text>
      <Button variant="ghost" size="sm" onPress={copy}>Copy</Button>
    </KitBox>
    {code ? <CodeView label={`Message ${index + 1} payload`} code={code} language={pretty.json?'json':undefined} wrap/> : <Text muted size="xs">(empty payload)</Text>}
    {m.encoding==='base64'&&<Text muted size="xs">Base64 payload</Text>}
    {m.payloadTruncated ? <Text muted size="xs">Payload truncated to fit one answer; the message is {m.bytes} bytes.</Text> : null}
    {code.length < pretty.code.length ? <Text muted size="xs">Showing the first {code.length} characters.</Text> : null}
    {entries.length > 0 && <KitBox className="d-message-chips" direction="row" wrap gap="xs">
      {entries.map(([key,value])=><KitBox className="d-message-chip" direction="row" gap="none">
        <Text muted>{key}</Text><Text>{typeof value==='string'?value:JSON.stringify(value)}</Text>
      </KitBox>)}
    </KitBox>}
    {controls}
  </KitBox>
}

/** The cards of one Get messages result, filtered, with export. `target` keys the filter. */
export function MessageResults({ target, vhost, queue, result, advanced=true, sqs=false }: { sqs?:boolean; target: string; vhost: string; queue: string; result: PeekResult; advanced?:boolean }) {
  const query = advanced ? read(filters)[target] ?? '' : ''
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
    {advanced&&<KitBox className="f1-form f1-message-filter" gap="md"><Input label="Filter messages" type="search" placeholder="text, or /regex/i" value={query} invalid={!!matcher.error}
      onChange={v => update(filters, all => ({ ...all, [target]: v }))}/>
    {matcher.error ? <Text tone="danger" size="xs">{matcher.error}</Text> : null}
    <Row justify="between" wrap gap="sm">
      <Text muted size="xs">{matcher.active ? `${matching.length} of ${result.messages.length} match` : `${result.messages.length} message${result.messages.length === 1 ? '' : 's'}`}</Text>
      <Button size="sm" variant="outline" icon="download" disabled={!matching.length || isBusy(exportId)} onPress={doExport}>Export JSON</Button>
    </Row>
    <StatusLine id={exportId}/></KitBox>}
    <MessageEditorStatus target={target}/>
    {shown.map(x => <MessageCard key={String(x.i)} target={target} index={x.i} m={x.m} budget={budget} advancedDetails={advanced} sqs={sqs} controls={<MessageOpen target={target} vhost={vhost} queue={queue} result={result} index={x.i}/>}/>)}
    {matching.length > shown.length ? <Text muted size="xs">Showing the first {shown.length} of {matching.length}; Export JSON saves all of them.</Text> : null}
  </Stack>
}

export function SqsDeathReasons({ messages, readOnly }: { messages: PeekResult['messages']; readOnly: boolean }) {
  const sample = readOnly ? [] : messages.flatMap(message => {
    const info = sqsMessageInfo(message)
    return info ? [info] : []
  })
  return <KitBox className="f1-panel f1-death-reason-panel" gap="none">
    <SectionHeader title="Why they died"/>
    {sample.length ? sample.map(info => <ListRow title={info.deadLetterSourceArn ?? 'Unknown source queue'}
      meta={info.sentAt == null ? undefined : new Date(info.sentAt).toLocaleString()}
      trailing={<Text muted>Receive count {info.receiveCount}</Text>}/>) :
      <Text muted>{readOnly ? 'No messages sampled.' : 'Use Get messages to inspect the source and receive count.'}</Text>}
  </KitBox>
}
