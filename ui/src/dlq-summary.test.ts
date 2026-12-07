import { assert, test } from 'orca/testing'
import type { PeekMessage } from './actions'
import { summarizeDeaths } from './dlq-summary'

const message = (properties: Record<string, unknown> = {}): PeekMessage => ({
  payload: '{}', encoding: 'string', bytes: 2, redelivered: false,
  exchange: 'orders.dlx', routingKey: 'orders.created', properties, remaining: 0
})
const death = (over: Record<string, unknown> = {}) => ({
  queue: 'orders.created', exchange: 'orders', reason: 'rejected',
  'routing-keys': ['created'], count: 1, time: '2026-01-01T00:00:00Z', ...over
})
const withDeaths = (...deaths: unknown[]) => message({ headers: { 'x-death': deaths } })

test('one death uses the most recent x-death entry and converts time to milliseconds', () => {
  assert.deepEqual(summarizeDeaths([withDeaths(death())]), {
    reasons: [{ reason: 'rejected', count: 1 }],
    sources: [{ queue: 'orders.created', exchange: 'orders', routingKeys: ['created'], count: 1 }],
    oldest: 1767225600000, newest: 1767225600000, total: 1
  })
})

test('counts repeated deaths, aggregates routing keys and ignores historical entries', () => {
  const summary = summarizeDeaths([
    withDeaths(death({ count: 4 }), death({ reason: 'expired', count: 100 })),
    withDeaths(death({ reason: 'expired', count: 2, 'routing-keys': ['updated'], time: 1767225601 })),
    withDeaths(death({ queue: 'email.send', exchange: 'email', reason: 'maxlen', count: 3 })),
    withDeaths(death({ reason: 'delivery_limit' })),
    withDeaths(death({ reason: 'custom' }))
  ])
  assert.deepEqual(summary.reasons, [
    { reason: 'rejected', count: 4 }, { reason: 'maxlen', count: 3 },
    { reason: 'expired', count: 2 }, { reason: 'delivery_limit', count: 1 }, { reason: 'other', count: 1 }
  ])
  assert.deepEqual(summary.sources[0], { queue: 'orders.created', exchange: 'orders', routingKeys: ['created', 'updated'], count: 8 })
  assert.equal(summary.total, 11)
  assert.equal(summary.oldest, 1767225600000)
  assert.equal(summary.newest, 1767225601000)
})

test('missing headers and malformed first entries are ignored', () => {
  assert.deepEqual(summarizeDeaths([
    message(), message({ headers: null }), withDeaths(null, death()), withDeaths('invalid'),
    withDeaths(death({ count: -1 })), withDeaths(death({ count: '3' })), withDeaths(death({ queue: null }))
  ]), { reasons: [], sources: [], oldest: null, newest: null, total: 0 })
})

test('invalid death time falls back to the message timestamp', () => {
  const summary = summarizeDeaths([message({
    timestamp: 1767225602, headers: { 'x-death': [death({ time: 'invalid', 'routing-keys': [1, 'created'] })] }
  })])
  assert.equal(summary.oldest, 1767225602000)
  assert.equal(summary.newest, 1767225602000)
  assert.deepEqual(summary.sources[0].routingKeys, ['created'])
})
