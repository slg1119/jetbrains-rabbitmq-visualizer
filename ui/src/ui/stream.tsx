import { atom, read, update, plugin, Input, Select, Text, CodeView, KeyValue } from 'orca'
import { prettyPayload } from '../actions'
import type { StreamBrowseResult, StreamOffset } from '../protocol-stream'
import { Button, ChipGroup, KitBox, ListRow, SectionHeader } from './kit'
import { isBusy, run, StatusLine } from './common'

type Mode = 'first' | 'last' | 'next' | 'offset'
type State = { mode: Mode; offset: string; count: string; result?: StreamBrowseResult; expanded?: number }
const states = atom<Record<string, State>>({})
const initial: State = { mode: 'first', offset: '', count: '20' }

export function StreamBrowser({ vhost, queue }: { vhost: string; queue: string }) {
  const key = JSON.stringify([vhost, queue]), id = 'stream:' + key
  const s = read(states)[key] ?? initial
  const edit = (patch: Partial<State>) => update(states, all => ({ ...all, [key]: { ...initial, ...all[key], ...patch } }))
  const number = Number(s.offset)
  const valid = /^\d+$/.test(s.offset) && Number.isSafeInteger(number) && number >= 0
  const offset: StreamOffset = s.mode === 'offset' ? number : s.mode
  const busy = isBusy(id)
  const fetch = (at: StreamOffset, append = false) => run(id, () => plugin.request('rmq.streamBrowse', { vhost, queue, offset: at, count: Number(s.count) }, { timeoutMs: 60_000 }), result => {
    edit({ result: append && s.result ? { ...result, messages: [...s.result.messages, ...result.messages] } : result, expanded: undefined })
    return result.messages.length ? {} : { text: 'No messages at this offset.' }
  })
  return <KitBox className="d-stream-browser f1-form f1-panel" gap="md">
    <SectionHeader title="Messages"/>
    <Text muted size="xs">Get messages is not supported for streams. Read by offset without removing messages.</Text>
    <ChipGroup<Mode> options={[{value:'first',label:'First'},{value:'last',label:'Last'},{value:'next',label:'Next'}]} value={s.mode} onChange={mode => edit({ mode, offset: '' })}/>
    <Input label="Offset number" value={s.offset} placeholder="Enter a nonnegative offset" invalid={s.mode === 'offset' && !valid} disabled={busy} onChange={value => edit({ mode: value === '' ? 'first' : 'offset', offset: value })}/>
    <Select label="Count" value={s.count} disabled={busy} options={['20','50','200'].map(value => ({value,label:value}))} onChange={count => edit({ count })}/>
    <Button variant="primary" disabled={busy || (s.mode === 'offset' && !valid)} onPress={() => fetch(offset)}>Read</Button>
    {busy && <Text muted size="xs">Reading stream…</Text>}
    <StatusLine id={id}/>
    {s.result?.messages.map((m, i) => {
      const time = m.properties.timestamp
      const date = typeof time === 'number' ? new Date(time * 1000) : null
      const label = date && Number.isFinite(date.getTime()) ? date.toISOString() : 'Time unavailable'
      const payload = prettyPayload(m.payload, m.encoding)
      return <KitBox gap="xs" key={String(i)}>
        <ListRow title={`Offset ${m.offset ?? 'unknown'}`} meta={`${m.routingKey || '(empty key)'} · ${label}`} onPress={() => edit({ expanded: s.expanded === i ? undefined : i })}/>
        <CodeView label="Payload preview" code={m.payload.slice(0, 100) || '(empty payload)'} wrap maxHeight="sm"/>
        {s.expanded === i && <KitBox gap="xs" padding="sm" border radius="sm">
          <KeyValue items={[{label:'Exchange',value:m.exchange || '(AMQP default)'},{label:'Properties',value:JSON.stringify(m.properties),code:true},{label:'Payload',value:`${m.bytes} bytes${m.payloadTruncated ? ' (truncated)' : ''}`}]}/>
          <CodeView label="Message payload" code={payload.code.slice(0, 64 * 1024)} language={payload.json ? 'json' : undefined} wrap maxHeight="md"/>
        </KitBox>}
      </KitBox>
    })}
    {s.result?.nextOffset != null && <Button disabled={busy} onPress={() => fetch(s.result!.nextOffset!, true)}>Load more</Button>}
  </KitBox>
}
