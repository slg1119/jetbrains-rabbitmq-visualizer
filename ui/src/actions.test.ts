import { assert, test } from 'orca/testing'
import { parseKeyValues, parseProperties, typedValue, prettyPayload, isJsonContentType, wholeNumberIn, publishSummary, utf8Bytes, checkPublish } from './actions'

test('parses key=value lines with typed values', () => {
  const { values, errors } = parseKeyValues('tenant=acme\n\n# comment\nattempt = 3\nratio=0.5\nurgent=true\noff=false\ntoken=a=b\nzip=007\nbig=12345678901234567890')
  assert.deepEqual(errors, [])
  assert.deepEqual(values, { tenant: 'acme', attempt: 3, ratio: 0.5, urgent: true, off: false, token: 'a=b', zip: '007', big: '12345678901234567890' })
  assert.deepEqual(parseKeyValues('a=1', false).values, { a: '1' })
  assert.equal(typedValue('-2'), -2)
  assert.equal(typedValue(''), '')
})

test('reports malformed and duplicate lines', () => {
  const { errors } = parseKeyValues('novalue\n=x\na=1\na=2')
  assert.equal(errors.length, 3)
  assert.match(errors[0], /Line 1/)
  assert.match(errors[2], /duplicate key "a"/)
})

test('parses message properties', () => {
  const ok = parseProperties('content_type=application/json\ncorrelation_id=c-1\npriority=5\nexpiration=60000\napp_id=orca')
  assert.deepEqual(ok.errors, [])
  assert.deepEqual(ok.values, { contentType: 'application/json', properties: { correlation_id: 'c-1', priority: 5, expiration: '60000', app_id: 'orca' } })
  const bad = parseProperties('priority=high\nexpiration=soon\ncolour=red')
  assert.equal(bad.errors.length, 3)
  assert.match(bad.errors[2], /Unknown property "colour"/)
})

test('payload helpers', () => {
  assert.equal(isJsonContentType('application/json'), true)
  assert.equal(isJsonContentType('application/vnd.api+json; charset=utf-8'), true)
  assert.equal(isJsonContentType('text/plain'), false)
  assert.deepEqual(prettyPayload('{"a":1}', 'string'), { code: '{\n  "a": 1\n}', json: true })
  assert.deepEqual(prettyPayload('{"a":1}', 'base64'), { code: '{"a":1}', json: false })
  assert.deepEqual(prettyPayload('hello', 'string'), { code: 'hello', json: false })
  assert.equal(wholeNumberIn('3', 1, 100), 3)
  assert.equal(wholeNumberIn('0', 1, 100), null)
  assert.equal(wholeNumberIn('1.5', 1, 100), null)
  assert.equal(utf8Bytes('한'), 3)
  assert.deepEqual(publishSummary({ sent: 1, routed: 1, unrouted: 0 }), { tone: 'success', text: 'Message published.' })
  assert.deepEqual(publishSummary({ sent: 1, routed: 0, unrouted: 1 }), { tone: 'warning', text: 'Message published, but not routed.' })
  assert.equal(publishSummary({ sent: 3, routed: 3, unrouted: 0 }).text, 'Published 3 messages.')
})

test('checks the publish form', () => {
  const draft = { headers: 'a=1', properties: 'content_type=application/json', payload: '{"ok":true}', encoding: 'string' as const, repeat: '1' }
  const ok = checkPublish(draft, '', 'jobs')
  assert.deepEqual([ok.blockers, ok.warnings, ok.repeat, ok.contentType, ok.headers], [[], [], 1, 'application/json', { a: 1 }])
  assert.deepEqual(checkPublish({ ...draft, payload: 'nope' }, '', 'jobs').warnings.length, 1)
  assert.match(checkPublish({ ...draft, payload: 'x'.repeat(61 * 1024) }, '', 'jobs').blockers[0], /the limit is 60 KiB/)
  assert.equal(checkPublish({ ...draft, payload: 'x'.repeat(60 * 1024) }, '', 'jobs').blockers.length, 0)
  assert.match(checkPublish({ ...draft, repeat: '101' }, '', 'jobs').blockers[0], /Repeat/)
  assert.match(checkPublish({ ...draft, encoding: 'base64', payload: '%%' }, '', 'jobs').blockers[0], /base64/)
  assert.match(checkPublish(draft, '', '').blockers[0], /routing key/)
  assert.equal(checkPublish(draft, 'fanout', '').blockers.length, 0)
})
