import { atom, read, set, update, plugin, Button, Checkbox, Input, Select, Switch, Textarea, Row, Text } from 'orca'
import { EXCHANGE_TYPES, exchangeNameProblem, parseKeyValues, type DeclareExchangeRequest, type BindingTarget } from '../actions'
import type { QueueDetail } from '../console-model'
import { readOnly } from './actions'
import { arm, disarm, run, StatusLine, Problems, TwoStep, isBusy, isArmed } from './common'
import { KitBox, Button as KitButton } from './kit'

type Validation = { submitted?: boolean; edited?: Record<string, boolean> }
const validation = atom<Record<string, Validation>>({})
function formValidation(id: string) {
  const current = read(validation)[id] ?? {}
  return {
    show: (field: string) => !!(current.submitted || current.edited?.[field]),
    edit: (field: string) => update(validation, all => ({ ...all, [id]: { ...all[id], edited: { ...all[id]?.edited, [field]: true } } })),
    submit: () => update(validation, all => ({ ...all, [id]: { ...all[id], submitted: true } })),
    reset: () => update(validation, all => ({ ...all, [id]: {} }))
  }
}

const exchangeOpen = atom(false)
const exchangeDraft = atom<DeclareExchangeRequest>({ vhost: '/', name: '', type: 'direct', durable: true, autoDelete: false, internal: false })
export function AddExchange({ onDone }: { onDone: () => void }) {
  if (read(readOnly)) return null
  const d = read(exchangeDraft)
  const edit = (patch: Partial<DeclareExchangeRequest>) => update(exchangeDraft, old => ({ ...old, ...patch }))
  const id = 'declare-exchange'
  const check = formValidation(id)
  const problem = exchangeNameProblem(d.name)
  const vhostProblem = !d.vhost.trim() ? 'Vhost must be a non-empty string.' : undefined
  const errors = [...(vhostProblem && check.show('vhost') ? [vhostProblem] : []), ...(problem && check.show('name') ? [problem] : [])]
  if (!read(exchangeOpen)) return <Row><Button variant="ghost" icon="add" onPress={() => { check.reset(); set(exchangeOpen, true) }}>Add exchange</Button></Row>
  const add = () => {
    check.submit()
    if (problem || vhostProblem) return
    return run(id, () => plugin.request('rmq.declareExchange', d), () => ({ tone: 'success', text: 'Exchange added.' })).then(changed => {
      if (changed) { edit({ name: '' }); check.reset(); onDone() }
    })
  }
  return <KitBox className="f1-form f1-panel" gap="md">
    <Row align="center"><Text weight="semibold">Add exchange</Text><KitBox grow/><Button variant="ghost" onPress={() => set(exchangeOpen, false)}>Cancel</Button></Row>
    <Input label="Virtual host" value={d.vhost} invalid={!!vhostProblem && check.show('vhost')} onChange={v => { check.edit('vhost'); edit({ vhost: v }) }}/>
    <Input label="Name" value={d.name} invalid={!!problem && check.show('name')} onChange={v => { check.edit('name'); edit({ name: v }) }}/>
    <Select label="Type" value={d.type} options={EXCHANGE_TYPES.map(value => ({ value, label: value }))} onChange={v => edit({ type: v as DeclareExchangeRequest['type'] })}/>
    <Switch label="Durable" checked={d.durable} onChange={v => edit({ durable: v })}/>
    <Switch label="Auto delete" checked={d.autoDelete} onChange={v => edit({ autoDelete: v })}/>
    <Switch label="Internal" checked={d.internal} onChange={v => edit({ internal: v })}/>
    <Problems items={errors}/>
    <KitButton variant="primary" icon="add" disabled={isBusy(id)} onPress={add}>Add exchange</KitButton>
    <StatusLine id={id}/>
  </KitBox>
}

const deleting = atom<string | null>(null)
const unused = atom<Record<string, boolean>>({})
const deleteId = (vhost: string, name: string) => 'delete-exchange:' + JSON.stringify([vhost, name])
export function openDeleteExchange(vhost: string, name: string) {
  disarm()
  update(unused, all => ({ ...all, [deleteId(vhost, name)]: true }))
  set(deleting, deleteId(vhost, name))
}
export function DeleteExchange({ vhost, name, onDone }: { vhost: string; name: string; onDone: () => void }) {
  const id = deleteId(vhost, name)
  if (read(readOnly) || exchangeNameProblem(name) || read(deleting) !== id) return null
  const ifUnused = read(unused)[id] !== false
  const remove = () => run(id, () => plugin.request('rmq.deleteExchange', { vhost, name, ifUnused }), () => ({ tone: 'success', text: 'Exchange deleted.' })).then(changed => {
    if (changed) { set(deleting, null); onDone() }
  })
  return <KitBox className="f1-form" gap="md">
    <Checkbox label="Only if unused" checked={ifUnused} onChange={v => update(unused, all => ({ ...all, [id]: v }))}/>
    <Row wrap gap="sm">
      <Button variant="ghost" onPress={() => { disarm(); set(deleting, null) }}>Cancel</Button>
      <Button tone="danger" icon="delete" disabled={isBusy(id)} onPress={() => {
        if (isArmed(id)) { disarm(); return remove() }
        arm(id)
      }}>{isArmed(id) ? `Confirm delete ${name}` : `Delete ${name}`}</Button>
    </Row>
    <StatusLine id={id}/>
  </KitBox>
}

type BindingDraft = { other: string; destinationType: BindingTarget['destinationType']; routingKey: string; args: string }
const blankBinding: BindingDraft = { other: '', destinationType: 'queue', routingKey: '', args: '' }
const openBinding = atom<string | null>(null)
const bindingDrafts = atom<Record<string, BindingDraft>>({})
export function AddBinding({ vhost, name, kind, onDone }: { vhost: string; name: string; kind: 'queue' | 'exchange'; onDone: () => void }) {
  if (read(readOnly) || (kind === 'exchange' && (!name || name === 'amq.default'))) return null
  const id = 'bind:' + JSON.stringify([kind, vhost, name])
  const d = read(bindingDrafts)[id] ?? blankBinding
  const edit = (patch: Partial<BindingDraft>) => update(bindingDrafts, all => ({ ...all, [id]: { ...d, ...patch } }))
  const check = formValidation(id)
  if (read(openBinding) !== id) {
    const button = <Button variant="ghost" icon="add" onPress={() => { check.reset(); set(openBinding, id) }}>Add binding</Button>
    return kind === 'exchange' ? <KitBox className="f1-add-binding" direction="row">{button}</KitBox> : <Row>{button}</Row>
  }
  const source = kind === 'queue' ? d.other : name
  const destination = kind === 'queue' ? name : d.other
  const args = parseKeyValues(d.args)
  const vhostProblem = !vhost.trim() ? 'Vhost must be a non-empty string.' : undefined
  const sourceProblem = !source.trim() || source === 'amq.default' ? 'Source exchange must be non-empty and not the default exchange.' : undefined
  const destinationProblem = !destination.trim() ? 'Destination must be non-empty.' : undefined
  const otherProblem = kind === 'queue' ? sourceProblem : destinationProblem
  const errors = [
    ...(vhostProblem && check.show('vhost') ? [vhostProblem] : []),
    ...(sourceProblem && check.show(kind === 'queue' ? 'other' : 'source') ? [sourceProblem] : []),
    ...(destinationProblem && check.show(kind === 'exchange' ? 'other' : 'destination') ? [destinationProblem] : []),
    ...(check.show('args') ? args.errors : [])
  ]
  const add = () => {
    check.submit()
    if (vhostProblem || sourceProblem || destinationProblem || args.errors.length) return
    return run(id, () => plugin.request('rmq.bind', { vhost, source, destination, destinationType: kind === 'queue' ? 'queue' : d.destinationType, routingKey: d.routingKey, arguments: args.values }), () => ({ tone: 'success', text: 'Binding added.' })).then(changed => {
      if (changed) { edit(blankBinding); check.reset(); onDone() }
    })
  }
  return <KitBox className="f1-form f1-panel" gap="md">
    <Row align="center"><Text weight="semibold">Add binding</Text><KitBox grow/><Button variant="ghost" onPress={() => set(openBinding, null)}>Cancel</Button></Row>
    {kind === 'exchange' && <Select label="Destination type" value={d.destinationType} options={[{ value: 'queue', label: 'Queue' }, { value: 'exchange', label: 'Exchange' }]} onChange={v => edit({ destinationType: v === 'exchange' ? 'exchange' : 'queue' })}/>}
    <Input label={kind === 'queue' ? 'Source exchange' : 'Destination name'} value={d.other} invalid={!!otherProblem && check.show('other')} onChange={v => { check.edit('other'); edit({ other: v }) }}/>
    <Input label="Routing key" value={d.routingKey} onChange={v => edit({ routingKey: v })}/>
    <Textarea label="Arguments" rows={3} value={d.args} placeholder="key=value per line" invalid={!!args.errors.length && check.show('args')} onChange={v => { check.edit('args'); edit({ args: v }) }}/>
    <Problems items={errors}/>
    <KitButton variant="primary" icon="add" disabled={isBusy(id)} onPress={add}>Add binding</KitButton>
    <StatusLine id={id}/>
  </KitBox>
}
export function Unbind({ vhost, binding: b, onDone }: { vhost: string; binding: QueueDetail['bindings'][number]; onDone: () => void }) {
  if (read(readOnly) || !b.source || b.source === 'amq.default' || !b.propertiesKey || (b.destinationType !== 'queue' && b.destinationType !== 'exchange')) return null
  const input = { vhost, source: b.source, destination: b.destination, destinationType: b.destinationType, propertiesKey: b.propertiesKey } as const
  const id = 'unbind:' + JSON.stringify(input)
  const remove = () => run(id, () => plugin.request('rmq.unbind', { ...input, destinationType: input.destinationType as BindingTarget['destinationType'] }), () => ({ tone: 'success', text: 'Binding removed.' })).then(changed => { if (changed) onDone() })
  return <KitBox className={'d-binding-action' + (isArmed(id) ? ' armed' : '')} gap="xs"><TwoStep persistent id={id} label="Unbind" confirm="Confirm unbind" onConfirm={remove} busy={isBusy(id)}/><StatusLine id={id}/></KitBox>
}
