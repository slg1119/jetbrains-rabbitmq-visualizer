// Pure comparison of portable broker definitions; account and runtime data are excluded.

export type DefinitionKind = 'vhosts' | 'queues' | 'exchanges' | 'bindings' | 'policies'
export type DefinitionValue = null | boolean | number | string | DefinitionValue[] | { [key: string]: DefinitionValue }
export type DefinitionItem = { [key: string]: DefinitionValue }
export type NormalizedDefinitions = Record<DefinitionKind, DefinitionItem[]>
export type DefinitionChange = { key: string; file: DefinitionItem; broker: DefinitionItem; fields: string[] }
export type DefinitionKindDiff = { added: DefinitionItem[]; removed: DefinitionItem[]; changed: DefinitionChange[] }
export type DefinitionsDiff = Record<DefinitionKind, DefinitionKindDiff>

const kinds: DefinitionKind[] = ['vhosts', 'queues', 'exchanges', 'bindings', 'policies']
const portableFields: Record<DefinitionKind, readonly string[]> = {
  vhosts: ['name', 'description', 'tags', 'default_queue_type', 'metadata'],
  queues: ['vhost', 'name', 'type', 'durable', 'auto_delete', 'arguments'],
  exchanges: ['vhost', 'name', 'type', 'durable', 'auto_delete', 'internal', 'arguments'],
  bindings: ['vhost', 'source', 'destination', 'destination_type', 'routing_key', 'arguments'],
  policies: ['vhost', 'name', 'pattern', 'apply-to', 'definition', 'priority']
}

const obj = (value: unknown): Record<string, unknown> | null =>
  value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
const str = (value: unknown): string => typeof value === 'string' ? value : ''
const compare = (a: string, b: string) => a < b ? -1 : a > b ? 1 : 0
const sensitive = (key: string) => /password|passwd|passphrase/i.test(key)

/** Canonicalize object keys recursively, preserving array order (which may be semantic). */
function canonical(value: unknown): DefinitionValue | undefined {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value
  if (typeof value === 'number') return Number.isFinite(value) ? value : undefined
  if (Array.isArray(value)) {
    return value.map(item => canonical(item) ?? null)
  }
  const record = obj(value)
  if (!record) return undefined
  const entries: [string, DefinitionValue][] = []
  for (const key of Object.keys(record).sort(compare)) {
    if (sensitive(key)) continue
    const normalized = canonical(record[key])
    if (normalized !== undefined) entries.push([key, normalized])
  }
  return Object.fromEntries(entries)
}

function keyOf(kind: DefinitionKind, item: DefinitionItem): string {
  if (kind === 'vhosts') return str(item.name)
  const vhost = str(item.vhost)
  if (kind === 'bindings')
    return `${vhost}/${str(item.source)}→${str(item.destination)}(${str(item.destination_type)})#${str(item.routing_key)}`
  return `${vhost}/${str(item.name)}`
}

const serialized = (item: DefinitionItem) => JSON.stringify(item)

export function normalizeDefinitions(json: unknown): NormalizedDefinitions {
  const source = obj(json) ?? {}
  const normalized: NormalizedDefinitions = { vhosts: [], queues: [], exchanges: [], bindings: [], policies: [] }
  for (const kind of kinds) {
    const items = source[kind]
    if (!Array.isArray(items)) continue
    for (const raw of items) {
      const record = obj(raw)
      if (!record) continue
      const entries: [string, DefinitionValue][] = []
      for (const field of [...portableFields[kind]].sort(compare)) {
        if (!Object.prototype.hasOwnProperty.call(record, field)) continue
        const value = canonical(record[field])
        if (value !== undefined) entries.push([field, value])
      }
      normalized[kind].push(Object.fromEntries(entries))
    }
    normalized[kind].sort((a, b) => compare(keyOf(kind, a), keyOf(kind, b)) || compare(serialized(a), serialized(b)))
  }
  return normalized
}

function grouped(kind: DefinitionKind, items: DefinitionItem[]): Map<string, DefinitionItem[]> {
  const map = new Map<string, DefinitionItem[]>()
  for (const item of items) {
    const key = keyOf(kind, item)
    const existing = map.get(key)
    if (existing) existing.push(item)
    else map.set(key, [item])
  }
  return map
}

/** Arguments and policy definitions are compared structurally; fields names are top-level keys. */
export function diffDefinitions(file: unknown, broker: unknown): DefinitionsDiff {
  const a = normalizeDefinitions(file), b = normalizeDefinitions(broker)
  const out = {} as DefinitionsDiff
  for (const kind of kinds) {
    const left = grouped(kind, a[kind]), right = grouped(kind, b[kind])
    const diff: DefinitionKindDiff = { added: [], removed: [], changed: [] }
    for (const key of [...new Set([...left.keys(), ...right.keys()])].sort(compare)) {
      const remainingBroker = [...(right.get(key) ?? [])]
      const remainingFile: DefinitionItem[] = []
      // Multiple bindings may share the requested key but differ in arguments.
      // Cancel exact matches first, then pair unmatched items deterministically.
      for (const item of left.get(key) ?? []) {
        const index = remainingBroker.findIndex(other => serialized(item) === serialized(other))
        if (index >= 0) remainingBroker.splice(index, 1)
        else remainingFile.push(item)
      }
      const paired = Math.min(remainingFile.length, remainingBroker.length)
      for (let i = 0; i < paired; i++) {
        const f = remainingFile[i], r = remainingBroker[i]
        const fields = [...new Set([...Object.keys(f), ...Object.keys(r)])].sort(compare)
          .filter(field => JSON.stringify(f[field]) !== JSON.stringify(r[field]))
        diff.changed.push({ key, file: f, broker: r, fields })
      }
      diff.removed.push(...remainingFile.slice(paired))
      diff.added.push(...remainingBroker.slice(paired))
    }
    out[kind] = diff
  }
  return out
}

export function formatDefinitions(json: unknown): string {
  return JSON.stringify(normalizeDefinitions(json), null, 2)
}
