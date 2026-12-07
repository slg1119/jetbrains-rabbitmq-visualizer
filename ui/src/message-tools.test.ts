import { assert, test } from 'orca/testing'
import {
  detectDlqSource, stripDeathHeaders, hasDeathHeaders, parseRedriveCount, redriveSummary,
  parseQuery, messageMatcher, exportMessages, parseExport, safeFileName,
  saveTemplate, deleteTemplate, templatesFor, splitTemplateValue, recordPublish, payloadPreview, truncateUtf8,
  GLOBAL_SCOPE, MAX_HISTORY, queueKey, type PublishFields, fitMessages, looksTruncated
} from './message-tools'
import type { PeekMessage } from './actions'

test('fitMessages trims large payloads to a total budget and marks them', () => {
  const m = (payload: string, over: Partial<PeekMessage> = {}): PeekMessage => ({
    payload, encoding: 'string', bytes: new TextEncoder().encode(payload).length, redelivered: false, exchange: '', routingKey: 'q', properties: {}, remaining: 0, ...over
  })
  const small = [m('a'), m('b')]
  assert.deepEqual(fitMessages(small, 10_000), small, 'under budget: unchanged')
  const out = fitMessages([m('tiny'), m('"'.repeat(5000)), m('é'.repeat(5000)), m('😀'.repeat(3000))], 6000)
  assert.ok(new TextEncoder().encode(JSON.stringify({ messages: out, remaining: 0 })).length <= 6000)
  assert.equal(out[0].payload, 'tiny')
  assert.equal(out[0].payloadTruncated, undefined)
  assert.deepEqual(out.slice(1).map(x => x.payloadTruncated), [true, true, true])
  assert.equal(out[1].bytes, 5000, 'original size kept')
  assert.ok(out[3].payload.length % 2 === 0 && !/[\uD800-\uDBFF]$/.test(out[3].payload), 'no split surrogate pair')
  // A payload the server already cut is marked even when it fits.
  assert.equal(fitMessages([m('abc', { bytes: 100 })])[0].payloadTruncated, true)
  assert.equal(looksTruncated({ payload: btoa('hello'), encoding: 'base64', bytes: 5 }), false)
  assert.equal(looksTruncated({ payload: btoa('hel'), encoding: 'base64', bytes: 5 }), true)
})

test('detects a DLQ source by x-dead-letter-routing-key, then by name', () => {
  const queues = [
    { name: 'orders', vhost: '/', arguments: { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'orders.failed' } },
    { name: 'orders.failed', vhost: '/', arguments: {} },
    { name: 'jobs', vhost: '/', arguments: {} },
    { name: 'jobs.dlq', vhost: '/', arguments: {} },
    { name: 'other', vhost: 'staging', arguments: { 'x-dead-letter-routing-key': 'jobs.dlq' } }
  ]
  assert.deepEqual(detectDlqSource(queues, '/', 'orders.failed'), { name: 'orders', reason: 'dead-letter-routing-key' })
  // The staging queue names jobs.dlq, but lives in another vhost: only a staging DLQ matches it.
  assert.deepEqual(detectDlqSource(queues, '/', 'jobs.dlq'), { name: 'jobs', reason: 'name' })
  assert.deepEqual(detectDlqSource(queues, 'staging', 'jobs.dlq'), { name: 'other', reason: 'dead-letter-routing-key' })
  assert.equal(detectDlqSource(queues, 'staging', 'orders.failed'), null)
  assert.equal(detectDlqSource(queues, '/', 'jobs'), null)
  assert.deepEqual(detectDlqSource([{ name: 'a' }, { name: 'a-dlq' }], '/', 'a-dlq'), { name: 'a', reason: 'name' })
})

test('strips x-death headers and keeps the rest', () => {
  const props = {
    delivery_mode: 2, content_type: 'application/json',
    headers: { 'x-death': [{ count: 1, queue: 'jobs' }], 'x-first-death-reason': 'rejected', 'x-first-death-queue': 'jobs', 'x-last-death-reason': 'rejected', tenant: 'acme', 'x-retry': 2 }
  }
  assert.equal(hasDeathHeaders(props), true)
  const out = stripDeathHeaders(props)
  assert.deepEqual(out, { delivery_mode: 2, content_type: 'application/json', headers: { tenant: 'acme', 'x-retry': 2 } })
  assert.equal(hasDeathHeaders(out), false)
  assert.ok(props.headers['x-death'], 'input is not changed')
  assert.deepEqual(stripDeathHeaders({ headers: { 'x-death': [] } }), {})
  assert.deepEqual(stripDeathHeaders({ priority: 1 }), { priority: 1 })
})

test('parses redrive counts and words results', () => {
  assert.equal(parseRedriveCount('all'), 'all')
  assert.equal(parseRedriveCount(' ALL '), 'all')
  assert.equal(parseRedriveCount('3'), 3)
  assert.equal(parseRedriveCount('10000'), 10000)
  assert.equal(parseRedriveCount('10001'), null)
  assert.equal(parseRedriveCount('0'), null)
  assert.equal(parseRedriveCount('1.5'), null)
  assert.deepEqual(redriveSummary({ moved: 3, failed: 0, returned: 0, method: 'republish' }, 'jobs'), { tone: 'success', text: 'Moved 3 messages to jobs.' })
  assert.equal(redriveSummary({ moved: 0, failed: 0, returned: 0, method: 'shovel' }, 'jobs').text, 'No messages to move.')
  const partial = redriveSummary({ moved: 2, failed: 3, returned: 3, method: 'republish', error: 'boom' }, 'jobs')
  assert.equal(partial.tone, 'warning')
  assert.match(partial.text, /3 messages were returned to the source queue\. Stopped: boom/)
  assert.equal(redriveSummary({ moved: 2, failed: 3, returned: 1, method: 'republish' }, 'jobs').tone, 'danger')
})

const msg = (over: Partial<PeekMessage> = {}): PeekMessage => ({
  payload: '{"order":42,"status":"FAILED"}', encoding: 'string', bytes: 30, redelivered: false, exchange: 'orders',
  routingKey: 'orders.created', properties: { headers: { tenant: 'acme' }, content_type: 'application/json' }, remaining: 0, ...over
})

test('search matcher: text, regex and invalid regex', () => {
  assert.equal(parseQuery('').kind, 'none')
  assert.equal(parseQuery('abc').kind, 'text')
  assert.equal(parseQuery('/a+b/i').kind, 'regex')
  assert.equal(parseQuery('/(/').kind, 'error')
  const m = msg()
  assert.equal(messageMatcher('failed').test(m), true, 'payload, case-insensitive')
  assert.equal(messageMatcher('ACME').test(m), true, 'headers')
  assert.equal(messageMatcher('application/json').test(m), true, 'properties')
  assert.equal(messageMatcher('orders.created').test(m), true, 'routing key')
  assert.equal(messageMatcher('missing').test(m), false)
  assert.equal(messageMatcher('/"order":\\d+/').test(m), true)
  assert.equal(messageMatcher('/^FAILED$/').test(m), false)
  assert.equal(messageMatcher('/status":"failed/i').test(m), true)
  const bad = messageMatcher('/[unclosed/')
  assert.match(bad.error ?? '', /Invalid regular expression/)
  assert.equal(bad.active, false)
  assert.equal(bad.test(m), true, 'an invalid regex does not hide messages')
  assert.equal(messageMatcher('  ').active, false)
  // Base64 payloads are searched as decoded text too.
  assert.equal(messageMatcher('hello').test(msg({ payload: btoa('hello world'), encoding: 'base64', properties: {} })), true)
})

test('export JSON and file names', () => {
  const data = JSON.parse(exportMessages('/', 'jobs', [msg(), msg({ payload: 'cut', bytes: 100 })], 'failed', Date.UTC(2026, 0, 2)))
  assert.equal(data.queue, 'jobs')
  assert.equal(data.filter, 'failed')
  assert.equal(data.count, 2)
  assert.equal(data.exportedAt, '2026-01-02T00:00:00.000Z')
  assert.equal(data.messages[0].routingKey, 'orders.created')
  assert.equal(data.messages[0].truncated, undefined)
  assert.equal(data.messages[1].truncated, true)
  assert.equal(JSON.parse(exportMessages('/', 'q', [], '', 0)).filter, undefined)
  assert.equal(safeFileName('orders/dead letters:1'), 'orders_dead_letters_1')
  assert.equal(safeFileName('///'), 'queue')
})

const fields = (payload: string, over: Partial<PublishFields> = {}): PublishFields =>
  ({ persistent: true, headers: 'a=1', properties: 'content_type=application/json', payload, encoding: 'string', routingKey: '', ...over })

test('template store helpers', () => {
  const target = queueKey('/', 'jobs')
  let store = saveTemplate({}, target, ' first ', fields('{"n":1}'), 1)
  store = saveTemplate(store, GLOBAL_SCOPE, 'shared', fields('{"g":1}'), 2)
  store = saveTemplate(store, target, 'second', fields('{"n":2}'), 3)
  store = saveTemplate(store, target, 'first', fields('{"n":3}'), 4)
  assert.equal(saveTemplate(store, target, '   ', fields('x'), 5), store, 'blank names are ignored')
  const options = templatesFor(store, target)
  assert.deepEqual(options.map(o => o.label), ['first', 'second', 'shared (global)'])
  assert.equal(options[0].template.payload, '{"n":3}', 'same name replaces')
  assert.deepEqual(splitTemplateValue(options[2].value), { scope: GLOBAL_SCOPE, name: 'shared' })
  assert.equal(splitTemplateValue('nope'), null)
  assert.deepEqual(templatesFor(store, queueKey('/', 'other')).map(o => o.label), ['shared (global)'])
  store = deleteTemplate(store, target, 'first')
  store = deleteTemplate(store, target, 'second')
  assert.equal(store[target], undefined)
  assert.equal(store[GLOBAL_SCOPE].length, 1)
})

test('publish history keeps 20 per target and cuts payloads to 8 KiB', () => {
  const target = queueKey('/', 'jobs')
  let store = {}
  for (let i = 0; i < 25; i++) store = recordPublish(store, target, fields(`{"i":${i}}`), 1, i)
  const entries = (store as Record<string, { payload: string; at: number }[]>)[target]
  assert.equal(entries.length, MAX_HISTORY)
  assert.equal(entries[0].payload, '{"i":24}')
  const big = recordPublish({}, target, fields('한'.repeat(5000)), 2, 1)[target][0]
  assert.equal(big.truncated, true)
  assert.equal(big.repeat, 2)
  assert.ok(new TextEncoder().encode(big.payload).length <= 8 * 1024)
  assert.equal(big.payload, '한'.repeat(2730), 'cut on a character boundary')
  let many = {}
  for (let i = 0; i < 55; i++) many = recordPublish(many, `queue:/q${i}`, fields('x'), 1, i)
  assert.equal(Object.keys(many).length, 50)
  assert.equal((many as Record<string, unknown>)['queue:/q0'], undefined, 'oldest targets drop first')
  assert.equal(payloadPreview('  {\n "a": 1\n}  '), '{ "a": 1 }')
  assert.equal(payloadPreview('x'.repeat(100)).length, 80)
  assert.equal(payloadPreview(''), '(empty payload)')
  assert.deepEqual(truncateUtf8('abc', 10), { text: 'abc', truncated: false })
})

test('parseExport preserves saved payload encodings, routing and properties', () => {
  const data = { messages: [
    { payload: '{"id":1}', payloadEncoding: 'string', routingKey: 'orders', properties: { delivery_mode: 2, headers: { tenant: 'shop' } } },
    { payload: 'AAEC', payloadEncoding: 'base64', routingKey: 'email' }
  ] }
  assert.deepEqual(parseExport(JSON.stringify(data)), data.messages)
  const saved = msg({ payload: '{"id":1}', bytes: 8, routingKey: 'orders', properties: { delivery_mode: 2 } })
  assert.deepEqual(parseExport(exportMessages('/', 'orders', [saved], '', 0)), [
    { payload: saved.payload, payloadEncoding: saved.encoding, routingKey: saved.routingKey, properties: saved.properties }
  ])
  assert.deepEqual(parseExport('{"messages":[{"payload":"legacy"}]}'), [{ payload: 'legacy', payloadEncoding: 'string' }])
  assert.throws(() => parseExport('garbage'), /invalid JSON/)
  assert.throws(() => parseExport('{"messages":[{"payload":"cut","truncated":true}]}'), /truncated payload/)
})
