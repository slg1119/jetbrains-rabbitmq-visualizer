// Publish templates (per target and global) and the last 20 publishes per target, kept across panel runs.
import { atom, read, update, Stack, Row, Box, Text, Button, Input, Select, Checkbox, Collapsible, RelativeTime } from 'orca'
import {
  saveTemplate, deleteTemplate, templatesFor, splitTemplateValue, recordPublish, payloadPreview, GLOBAL_SCOPE,
  type PublishFields, type TemplateStore, type HistoryStore, type HistoryEntry
} from '../message-tools'

const templates = atom<TemplateStore>('publishTemplates', {}, { persist: 'plugin' })
const history = atom<HistoryStore>('publishHistory', {}, { persist: 'plugin' })
type TemplateUi = { selected: string; name: string; global: boolean }
const blankUi: TemplateUi = { selected: '', name: '', global: false }
const templateUi = atom<Record<string, TemplateUi>>('templateUi', {})

/** Called by the publish form after a successful publish. */
export function rememberPublish(target: string, fields: PublishFields, repeat: number) {
  update(history, h => recordPublish(h, target, fields, repeat, Date.now()))
}

type TemplatesProps = { target: string; fields: PublishFields; onLoad: (fields: PublishFields) => void }

export function Templates({ target, fields, onLoad }: TemplatesProps) {
  const ui = { ...blankUi, ...read(templateUi)[target] }
  const edit = (patch: Partial<TemplateUi>) => update(templateUi, all => ({ ...all, [target]: { ...blankUi, ...all[target], ...patch } }))
  const options = templatesFor(read(templates), target)
  const selected = options.find(o => o.value === ui.selected)
  const choose = (value: string) => {
    const option = options.find(o => o.value === value)
    if (!option) return
    edit({ selected: value, name: option.template.name, global: option.scope === GLOBAL_SCOPE })
    onLoad(option.template)
  }
  const save = () => {
    const name = ui.name.trim()
    if (!name) return
    const scope = ui.global ? GLOBAL_SCOPE : target
    update(templates, store => saveTemplate(store, scope, name, fields, Date.now()))
    edit({ selected: `${scope}\u0000${name}` })
  }
  const remove = () => {
    const parts = splitTemplateValue(ui.selected)
    if (!parts) return
    update(templates, store => deleteTemplate(store, parts.scope, parts.name))
    edit({ selected: '' })
  }
  return <Stack gap="xs">
    {options.length
      ? <Select label="Templates" placeholder="Load a template…" value={selected ? selected.value : ''} options={options.map(o => ({ value: o.value, label: o.label }))} onChange={choose}/>
      : <Text muted size="xs">No templates yet. Fill in the form, name it and save it.</Text>}
    <Row wrap gap="sm" align="end">
      <Input label="Template name" value={ui.name} maxLength={80} onChange={v => edit({ name: v })} onSubmit={save}/>
      <Checkbox label="Global" description="Offer it for every queue and exchange" checked={ui.global} onChange={v => edit({ global: v })}/>
    </Row>
    <Row wrap gap="sm">
      <Button variant="outline" icon="add" disabled={!ui.name.trim()} onPress={save}>Save as template</Button>
      <Button variant="ghost" icon="delete" disabled={!selected} onPress={remove}>Delete template</Button>
    </Row>
  </Stack>
}

type RecentProps = {
  target: string
  onLoad: (fields: PublishFields) => void
  /** Absent when resending is not allowed (readOnly). */
  onResend?: (entry: HistoryEntry) => void
  busy?: boolean
}

export function RecentPublishes({ target, onLoad, onResend, busy }: RecentProps) {
  const entries = read(history)[target] ?? []
  if (!entries.length) return null
  return <Collapsible title="Recent" description={`Last ${entries.length} publish${entries.length === 1 ? '' : 'es'}`}>
    <Stack gap="xs">
      {entries.map((e, i) => <Box key={`${e.at}-${i}`} border radius="sm" padding="sm" gap="xs">
        <Text size="sm" truncate>{payloadPreview(e.payload)}</Text>
        <Text muted size="xs"><RelativeTime at={e.at}/>{e.repeat > 1 ? ` · ×${e.repeat}` : ''}{e.routingKey ? ` · ${e.routingKey}` : ''}{e.truncated ? ' · payload cut to 8 KiB' : ''}</Text>
        <Row gap="sm">
          <Button size="sm" variant="outline" onPress={() => onLoad(e)}>Load</Button>
          {onResend ? <Button size="sm" variant="outline" icon="upload" disabled={busy || e.truncated} tooltip={e.truncated ? 'The stored payload was cut to 8 KiB; load it and edit instead.' : undefined} onPress={() => onResend(e)}>Resend</Button> : null}
        </Row>
      </Box>)}
    </Stack>
  </Collapsible>
}
