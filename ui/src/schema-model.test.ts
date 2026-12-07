import { assert, test } from 'orca/testing'
import { diffShape, driftOf, inferShape, mergeShape, observe, type ShapeStore } from './schema-model'

const key = '/|orders.created'
function add(store: ShapeStore, payload: string, count = 20): ShapeStore {
  for (let i = 0; i < count; i++) store = observe(store, key, payload, i)
  return store
}

test('stable payloads do not drift and observations are immutable', () => {
  const initial: ShapeStore = {}
  const baseline = add(initial, '{"id":1,"items":[{"sku":"A"}]}')
  const current = add(baseline, '{"id":2,"items":[{"sku":"B"}]}')
  assert.deepEqual(initial, {})
  assert.equal(driftOf(current, key), null)
  assert.equal(driftOf(current, '/|other'), null)
  assert.equal(current[key].baselineCount, 20)
  assert.equal(current[key].recent.length, 20)
  assert.deepEqual(current[key].baseline, baseline[key].baseline)
})

test('required field is removed only when it disappears from the recent window', () => {
  const baseline = add({}, '{"id":1,"items":[{"sku":"A","count":2}]}')
  assert.equal(driftOf(add(baseline, '{"id":2,"items":[{"count":1}]}', 19), key), null)
  assert.deepEqual(driftOf(add(baseline, '{"id":2,"items":[{"count":1}]}'), key), {
    added: [], removed: ['items[].sku'], changed: []
  })
})

test('type change and added field are reported at their paths', () => {
  const baseline = add({}, '{"id":1}')
  assert.deepEqual(driftOf(add(baseline, '{"id":"2","paid":true}'), key), {
    added: ['paid'], removed: [], changed: [{ path: 'id', from: 'number', to: 'string' }]
  })
})

test('optional fields missing in recent messages are not removed', () => {
  const baseline = add(add({}, '{"id":1,"note":"gift"}', 10), '{"id":2}', 10)
  assert.equal(driftOf(add(baseline, '{"id":3}'), key), null)
})

test('non JSON text and binary payloads', () => {
  assert.deepEqual(inferShape('order created'), { kind: 'text' })
  assert.deepEqual(inferShape('aGVsbG8='), { kind: 'binary' })
  assert.deepEqual(inferShape('AAEC/w=='), { kind: 'binary' })
  assert.deepEqual(inferShape('\x00\x01'), { kind: 'binary' })
  assert.deepEqual(inferShape('"hello"'), { kind: 'string' })
})

test('array items merge optional fields and flattened type unions', () => {
  const shape = inferShape('[{"sku":"A","qty":1},{"sku":null}]')
  assert.deepEqual(shape, { kind: 'array', element: { kind: 'object', fields: {
    qty: { shape: { kind: 'number' }, optional: true },
    sku: { shape: { kind: 'union', variants: [{ kind: 'null' }, { kind: 'string' }] }, optional: false }
  } } })
  const union = mergeShape(mergeShape(inferShape('1'), inferShape('true')), inferShape('1'))
  assert.deepEqual(union, { kind: 'union', variants: [{ kind: 'boolean' }, { kind: 'number' }] })
  assert.deepEqual(mergeShape(inferShape('[]'), shape), shape)
})

test('inference and merge bound fields and depth', () => {
  const shape = inferShape(JSON.stringify(Object.fromEntries(Array.from({ length: 205 }, (_, i) => ['f' + i, i]))))
  assert.equal(shape.kind === 'object' && Object.keys(shape.fields).length, 200)
  const merged = mergeShape(shape, inferShape('{"another":1}'))
  assert.equal(merged.kind === 'object' && Object.keys(merged.fields).length, 200)
  assert.deepEqual(diffShape(inferShape('{"a":{"a":{"a":{"a":{"a":{"a":{"hidden":1}}}}}}}'),
    inferShape('{"a":{"a":{"a":{"a":{"a":{"a":{"other":true}}}}}}}')), { added: [], removed: [], changed: [] })
})

test('prototype-named JSON fields remain ordinary fields', () => {
  assert.deepEqual(diffShape(inferShape('{}'), inferShape('{"__proto__":1,"constructor":2}')), {
    added: ['__proto__', 'constructor'], removed: [], changed: []
  })
})
