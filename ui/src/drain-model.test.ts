import { assert, test } from 'orca/testing'
import { estimateDrain, formatDrain, type DrainSample } from './drain-model'

const minute = 60_000
const samples = (depths: number[], net = 0): DrainSample[] => depths.map((ready, i) => ({
  t: i * minute, ready, unacked: 0, publishRate: Math.max(0, net / 60), deliverRate: Math.max(0, -net / 60)
}))

test('empty queue and unknown history', () => {
  assert.deepEqual(estimateDrain(samples([10, 0]), minute), { kind: 'empty' })
  assert.deepEqual(estimateDrain(samples([10]), 0), { kind: 'unknown' })
  assert.deepEqual(estimateDrain([], 0), { kind: 'unknown' })
})

test('draining with agreeing rates and depth', () => {
  assert.deepEqual(estimateDrain(samples([140, 130, 120], -10), 2 * minute), {
    kind: 'draining', etaMs: 12 * minute, confidence: 'high'
  })
})

test('observed depth wins over contradictory rates; unacked messages count', () => {
  const points = samples([140, 130, 120], 50).map(s => ({ ...s, ready: s.ready - 20, unacked: 20 }))
  assert.deepEqual(estimateDrain(points, 2 * minute), {
    kind: 'draining', etaMs: 12 * minute, confidence: 'low'
  })
})

test('growing and steady queues', () => {
  assert.deepEqual(estimateDrain(samples([100, 140, 180], 40), 2 * minute), { kind: 'growing', perMinute: 40 })
  assert.deepEqual(estimateDrain(samples([100, 100, 100], -100), 2 * minute), { kind: 'steady' })
})

test('noise below either one message or one percent per minute is steady', () => {
  assert.deepEqual(estimateDrain(samples([10, 12, 11]), 2 * minute), { kind: 'steady' })
  assert.deepEqual(estimateDrain(samples([1000, 1010, 1008]), 2 * minute), { kind: 'steady' })
})

test('format all drain estimate kinds', () => {
  assert.equal(formatDrain({ kind: 'empty' }), 'empty')
  assert.equal(formatDrain({ kind: 'unknown' }), '—')
  assert.equal(formatDrain({ kind: 'steady' }), 'steady')
  assert.equal(formatDrain({ kind: 'growing', perMinute: 40 }), 'growing +40/min')
  assert.equal(formatDrain({ kind: 'draining', etaMs: 12 * minute, confidence: 'high' }), 'empty in ~12 min')
  assert.equal(formatDrain({ kind: 'draining', etaMs: 180 * minute, confidence: 'low' }), 'empty in ~3 h')
})
