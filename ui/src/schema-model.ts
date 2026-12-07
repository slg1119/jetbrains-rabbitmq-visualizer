// Pure payload shape inference and bounded per-queue drift history.
import type { PeekMessage } from './actions'

export type ShapeField = { shape: Shape; optional: boolean }
export type Shape =
  | { kind: 'object'; fields: Record<string, ShapeField> }
  | { kind: 'array'; element: Shape | null }
  | { kind: 'union'; variants: Shape[] }
  | { kind: 'string' | 'number' | 'boolean' | 'null' | 'text' | 'binary' }

export type ShapeChange = { path: string; from: string; to: string }
export type ShapeDiff = { added: string[]; removed: string[]; changed: ShapeChange[] }
export type ShapeObservation = { at: number; shape: Shape }
export type ShapeHistory = { baseline: Shape; baselineCount: number; recent: ShapeObservation[] }
export type ShapeStore = Record<string, ShapeHistory>

const MAX_DEPTH = 6
const MAX_FIELDS = 200
const WINDOW = 20

/** Without payload encoding metadata, base64 is necessarily heuristic: avoid classifying
 * ordinary single words as binary, but recognize padded and distinctive encoded strings. */
function looksBinary(payload: string): boolean {
  if (/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]/.test(payload)) return true
  const s = payload.replace(/\s+/g, '')
  if (!s || s.length % 4 !== 0 || !/^[A-Za-z0-9+/]+={0,2}$/.test(s)) return false
  return s.endsWith('=') || /[+/]/.test(s) ||
    (s.length >= 8 && /[A-Z]/.test(s) && /[a-z]/.test(s) && /[0-9]/.test(s))
}

export function inferShape(payload: PeekMessage['payload']): Shape {
  let value: unknown
  try { value = JSON.parse(payload) } catch { return { kind: looksBinary(payload) ? 'binary' : 'text' } }
  const visit = (v: unknown, depth: number): Shape => {
    if (v === null) return { kind: 'null' }
    if (Array.isArray(v)) return {
      kind: 'array',
      element: depth >= MAX_DEPTH ? null : mergeAll(v.map(item => visit(item, depth + 1)))
    }
    if (typeof v === 'object') {
      const record = v as Record<string, unknown>
      const keys = depth >= MAX_DEPTH ? [] : Object.keys(record).sort().slice(0, MAX_FIELDS)
      return { kind: 'object', fields: Object.fromEntries(keys.map(key => [
        key, { shape: visit(record[key], depth + 1), optional: false }
      ])) }
    }
    if (typeof v === 'number') return { kind: 'number' }
    if (typeof v === 'boolean') return { kind: 'boolean' }
    return { kind: 'string' }
  }
  return visit(value, 0)
}

function mergeAll(shapes: readonly Shape[]): Shape | null {
  let result: Shape | null = null
  for (const shape of shapes) result = result === null ? shape : mergeShape(result, shape)
  return result
}

const ownField = (fields: Record<string, ShapeField>, key: string): ShapeField | undefined =>
  Object.prototype.hasOwnProperty.call(fields, key) ? fields[key] : undefined

/** Merge matching branches, flatten conflicting types into a deterministic union. */
export function mergeShape(a: Shape, b: Shape): Shape {
  if (a.kind === 'object' && b.kind === 'object') {
    const keys = [...new Set([...Object.keys(a.fields), ...Object.keys(b.fields)])].sort().slice(0, MAX_FIELDS)
    const entries = keys.map(key => {
      const left = ownField(a.fields, key), right = ownField(b.fields, key)
      const field = left && right
        ? { shape: mergeShape(left.shape, right.shape), optional: left.optional || right.optional }
        : { shape: (left ?? right)!.shape, optional: true }
      return [key, field] as const
    })
    return { kind: 'object', fields: Object.fromEntries(entries) }
  }
  if (a.kind === 'array' && b.kind === 'array') {
    return { kind: 'array', element: a.element && b.element ? mergeShape(a.element, b.element) : a.element ?? b.element }
  }
  if (a.kind === b.kind && a.kind !== 'union') return a
  const variants = new Map<string, Shape>()
  const add = (shape: Shape) => {
    if (shape.kind === 'union') { shape.variants.forEach(add); return }
    const known = variants.get(shape.kind)
    variants.set(shape.kind, known ? mergeShape(known, shape) : shape)
  }
  add(a); add(b)
  const merged = [...variants.keys()].sort().map(kind => variants.get(kind)!)
  return merged.length === 1 ? merged[0] : { kind: 'union', variants: merged }
}

const branches = (shape: Shape): Shape[] => shape.kind === 'union' ? shape.variants : [shape]
const label = (shape: Shape): string => branches(shape).map(s => s.kind).sort().join(' | ')

/** Missing optional baseline fields are not drift; a required field must disappear
 * completely from the current window before it is reported as removed. */
export function diffShape(baseline: Shape, current: Shape): ShapeDiff {
  const out: ShapeDiff = { added: [], removed: [], changed: [] }
  const walk = (a: Shape, b: Shape, path: string) => {
    const from = label(a), to = label(b)
    if (from !== to) out.changed.push({ path, from, to })
    for (const left of branches(a)) {
      const right = branches(b).find(s => s.kind === left.kind)
      if (left.kind === 'object' && right?.kind === 'object') {
        const keys = [...new Set([...Object.keys(left.fields), ...Object.keys(right.fields)])].sort()
        for (const key of keys) {
          const x = ownField(left.fields, key), y = ownField(right.fields, key)
          const next = path ? path + '.' + key : key
          if (!x) out.added.push(next)
          else if (!y) { if (!x.optional) out.removed.push(next) }
          else walk(x.shape, y.shape, next)
        }
      } else if (left.kind === 'array' && right?.kind === 'array' && left.element && right.element) {
        walk(left.element, right.element, path + '[]')
      }
    }
  }
  walk(baseline, current, '')
  return out
}

/** Keep the first 20 observed shapes as a fixed baseline; only recent shapes roll off. */
export function observe(store: ShapeStore, key: string, payload: PeekMessage['payload'], at: number): ShapeStore {
  const shape = inferShape(payload)
  const previous = Object.prototype.hasOwnProperty.call(store, key) ? store[key] : undefined
  const history: ShapeHistory = {
    baseline: !previous ? shape : previous.baselineCount < WINDOW ? mergeShape(previous.baseline, shape) : previous.baseline,
    baselineCount: Math.min(WINDOW, (previous?.baselineCount ?? 0) + 1),
    recent: [...(previous?.recent ?? []), { at, shape }].slice(-WINDOW)
  }
  return { ...store, [key]: history }
}

export function driftOf(store: ShapeStore, key: string): ShapeDiff | null {
  const history = Object.prototype.hasOwnProperty.call(store, key) ? store[key] : undefined
  if (!history) return null
  const recent = mergeAll(history.recent.map(point => point.shape))
  if (!recent) return null
  const diff = diffShape(history.baseline, recent)
  return diff.added.length || diff.removed.length || diff.changed.length ? diff : null
}
