// The Policies section uses the same draft to create or replace a policy.
import { atom, read, set, plugin, Code, Input, RadioGroup, Row, Select, Text, Textarea } from 'orca'
import { parseKeyValues, typedValue } from '../actions'
import { plural } from '../model'
import { isPolicyValue, policyProblem, type AdminResult, type PolicyTarget, type PutPolicyRequest } from '../protocol-admin'
import type { Topology } from '../topology-model'
import { readOnly } from './actions'
import { disarm, isBusy, run, setStatus, StatusLine, TwoStep } from './common'
import { Button, KitBox, ListRow } from './kit'

type PolicyRow = AdminResult['rows'][number]
type Draft = PolicyTarget & {
  editing: boolean
  pattern: string
  applyTo: PutPolicyRequest['applyTo']
  priority: string
  fields: Record<string, string>
  other: string
}
const draft = atom<Draft | null>(null)
const action = 'policy-write'
const presets = [
  ['message-ttl', 'Message TTL (ms)', 'number'],
  ['max-length', 'Max length', 'number'],
  ['max-length-bytes', 'Max length bytes', 'number'],
  ['overflow', 'Overflow', 'select'],
  ['dead-letter-exchange', 'Dead-letter exchange', 'text'],
  ['dead-letter-routing-key', 'Dead-letter routing key', 'text'],
  ['expires', 'Expires (ms)', 'number'],
  ['delivery-limit', 'Delivery limit', 'number']
] as const
const overflow = ['drop-head', 'reject-publish', 'reject-publish-dlx']

function policyDefinition(value: unknown) {
  const raw = String(value ?? '')
  if (raw.length > 500) return raw.slice(0, 499) + '…'
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? Object.entries(parsed).flatMap(([key, val], index) => [
        index ? ' · ' : '',
        <Code key={key}>{key + ': ' + (typeof val === 'string' ? val : JSON.stringify(val))}</Code>
      ])
      : raw
  } catch { return raw }
}

/** Key/value lines normally infer types. Quote strings when that would change their value. */
function otherLine(key: string, value: unknown) {
  if (!key || key !== key.trim() || key.startsWith('#') || /[=\r\n]/.test(key) || !isPolicyValue(value)) throw new Error()
  const plain = typeof value === 'string' && typedValue(value) === value && value === value.trim() && !/^(\[|")|[\r\n]/.test(value)
  return key + '=' + (plain ? value : JSON.stringify(value))
}

function openPolicy(vhost: string, row?: PolicyRow) {
  disarm()
  setStatus(action, {})
  const next: Draft = { editing: !!row, vhost, name: '', pattern: '', applyTo: 'all', priority: '0', fields: {}, other: '' }
  if (row) {
    next.name = String(row.name)
    next.pattern = String(row.pattern)
    next.priority = String(row.priority)
    next.applyTo = row.applyTo as Draft['applyTo']
    if (!['queues', 'exchanges', 'all'].includes(next.applyTo)) {
      setStatus(action, { tone: 'danger', text: 'This policy’s Apply to value is not supported by the editor.' })
      return
    }
    try {
      const definition = JSON.parse(String(row.definition))
      if (!definition || typeof definition !== 'object' || Array.isArray(definition)) throw new Error()
      const other: string[] = []
      for (const [key, value] of Object.entries(definition)) {
        const kind = presets.find(([name]) => name === key)?.[2]
        if ((kind === 'number' && typeof value === 'number') ||
          (kind === 'select' && typeof value === 'string' && overflow.includes(value)) ||
          (kind === 'text' && typeof value === 'string' && value && !/[\r\n]/.test(value))) {
          next.fields[key] = String(value)
        } else {
          // An explicit empty string (e.g. RabbitMQ's default exchange) differs from an unset field.
          other.push(otherLine(key, value))
        }
      }
      next.other = other.join('\n')
    } catch {
      setStatus(action, { tone: 'danger', text: 'This policy definition cannot be edited without losing data.' })
      return
    }
  }
  set(draft, next)
}

function integerField(label: string, value: string) {
  const number = Number(value)
  if (!/^-?\d+$/.test(value.trim()) || !Number.isSafeInteger(number)) throw new Error(`${label} must be an integer.`)
  return number
}

function policyRequest(d: Draft): PutPolicyRequest {
  const { values, errors } = parseKeyValues(d.other)
  if (errors.length) throw new Error(errors.join(' '))
  const definition: PutPolicyRequest['definition'] = { ...values }
  for (const [key, value] of Object.entries(values)) {
    if (typeof value === 'string' && (value.startsWith('[') || value.startsWith('"'))) {
      try { definition[key] = JSON.parse(value) }
      catch { throw new Error(`Use a quoted string or a list of strings for "${key}".`) }
    }
  }
  for (const [key, label, kind] of presets) {
    const value = d.fields[key]
    if (!value) continue
    if (key in definition) throw new Error(`Duplicate key "${key}" in Definition and Other keys.`)
    definition[key] = kind === 'number' ? integerField(label, value) : value
  }
  const priority = integerField('Priority', d.priority)
  const input = { vhost: d.vhost, name: d.name, pattern: d.pattern, applyTo: d.applyTo, priority, definition }
  const problem = policyProblem(input)
  if (problem) throw new Error(problem)
  return input
}

function queueHint({ vhost, pattern, applyTo }: Draft, topology: Topology | null) {
  // Only preview simple expressions against a small, already loaded inventory.
  if (!pattern.trim() || !vhost.trim() || applyTo === 'exchanges' || !topology || (topology.vhost && topology.vhost !== vhost) ||
    !Array.isArray(topology.queues) || topology.queues.length > 1000 || pattern.length > 128 ||
    /[(){}]|\\[1-9]/.test(pattern) || (pattern.match(/[+*?]/g)?.length ?? 0) > 2) return
  try {
    const re = new RegExp(pattern)
    return 'matches ' + plural(topology.queues.filter(q => q.vhost === vhost && re.test(q.name)).length, 'queue')
  } catch { return }
}

function PolicyForm({ d, topology, onSave }: { d: Draft; topology: Topology | null; onSave: () => void }) {
  const busy = isBusy(action)
  const edit = (patch: Partial<Draft>) => {
    setStatus(action, {})
    set(draft, { ...d, ...patch })
  }
  const hint = queueHint(d, topology)
  return <KitBox className="h-policy-form" gap="sm">
    <Text weight="semibold">{d.editing ? 'Edit policy' : 'Add policy'}</Text>
    <KitBox className="h-policy-grid" gap="sm">
      <Input label="Virtual host" disabled={busy || d.editing} value={d.vhost} onChange={vhost => edit({ vhost })}/>
      <Input label="Name" disabled={busy || d.editing} value={d.name} onChange={name => edit({ name })}/>
    </KitBox>
    <KitBox className="h-policy-pattern" gap="xs">
      <Input label="Pattern" disabled={busy} value={d.pattern} onChange={pattern => edit({ pattern })}/>
      {hint && <Text muted size="xs">{hint}</Text>}
    </KitBox>
    <RadioGroup label="Apply to" orientation="horizontal" value={d.applyTo} disabled={busy}
      options={[{ value: 'queues', label: 'Queues' }, { value: 'exchanges', label: 'Exchanges' }, { value: 'all', label: 'All' }]}
      onChange={value => edit({ applyTo: value as Draft['applyTo'] })}/>
    <Input label="Priority" disabled={busy} value={d.priority} onChange={priority => edit({ priority })}/>
    <Text weight="semibold">Definition</Text>
    <KitBox className="h-policy-grid f1-form" gap="sm">
      {presets.map(([key, label, kind]) => {
        const value = d.fields[key] ?? ''
        const onChange = (v: string) => edit({ fields: { ...d.fields, [key]: v } })
        return kind === 'select' ? <Select label={label} value={value || '@unset'} disabled={busy} onChange={v => onChange(v === '@unset' ? '' : v)}
          options={[{ value: '@unset', label: 'Not set' }, ...overflow.map(value => ({ value, label: value }))]}/>
          : <Input label={label} value={value} disabled={busy} onChange={onChange}/>
      })}
    </KitBox>
    <Textarea label="Other keys" placeholder="key=value per line" rows={3} disabled={busy} value={d.other} onChange={other => edit({ other })}/>
    <Row wrap gap="sm">
      <Button variant="primary" disabled={busy} onPress={onSave}>Save policy</Button>
      <Button disabled={busy} onPress={() => { set(draft, null); setStatus(action, {}) }}>Cancel</Button>
    </Row>
  </KitBox>
}

export function PolicyList({ rows, topology, onDone }: { rows: PolicyRow[]; topology: Topology | null; onDone: () => Promise<void> }) {
  const writable = !read(readOnly)
  const d = read(draft)
  const busy = isBusy(action)
  const save = async (input: Draft) => {
    const saved = await run(action, () => plugin.request('rmq.putPolicy', policyRequest(input)),
      () => ({ tone: 'success', text: `Policy "${input.name}" saved.` }))
    if (saved) { set(draft, null); await onDone() }
  }
  const remove = async (target: PolicyTarget) => {
    const deleted = await run(action, () => plugin.request('rmq.deletePolicy', target),
      () => ({ tone: 'success', text: `Policy "${target.name}" deleted.` }))
    if (deleted) await onDone()
  }
  return <KitBox className="h-policy-list" gap="xs">
    {writable && (d ? <PolicyForm d={d} topology={topology} onSave={() => save(d)}/>
      : <Row><Button icon="add" disabled={busy} onPress={() => openPolicy(topology?.vhost || '/')}>Add policy</Button></Row>)}
    {writable && <StatusLine id={action}/>}
    {rows.length ? rows.map(row => {
      const name = String(row.name ?? ''), vhost = String(row.vhost ?? '')
      const summary = [vhost === '/' ? '' : vhost, row.applyTo, Number(row.priority) ? `priority ${row.priority}` : ''].filter(Boolean).join(' · ')
      return <ListRow title={name} badges={<Code>{String(row.pattern ?? '')}</Code>}
        meta={policyDefinition(row.definition)}
        trailing={<KitBox className="h-policy-actions" gap="xs">
          <Text muted size="xs">{summary}</Text>
          {writable && <Row gap="xs" wrap>
            <Button disabled={!!d || busy} tooltip={`Edit ${name}`} onPress={() => openPolicy(vhost, row)}>Edit</Button>
            <TwoStep id={'delete-policy:' + JSON.stringify([vhost, name])} label="Delete" confirm={`Confirm delete ${name}`}
              busy={busy} disabled={!!d} onConfirm={() => remove({ vhost, name })}/>
          </Row>}
        </KitBox>}/>
    }) : <Text muted size="xs">No policies.</Text>}
  </KitBox>
}
