import { assert, test } from 'orca/testing'
import type { TapMessage } from '../protocol-tap'
import { describeTarget, mergeFeed, payloadText, prettyPayload, preview, tapErrorText, MAX_FEED } from './tap-feed'

const msg = (seq: number, payload = '{"orderId":"ord_1"}', payloadEncoding: TapMessage['payloadEncoding'] = 'string'): TapMessage => ({
  seq, ts: 1_700_000_000_000 + seq, exchange: 'orders', routingKey: 'order.created', redelivered: false, properties: {}, payload, payloadEncoding, bytes: payload.length, truncated: false
})

test('the feed keeps newest first, drops duplicates and stays bounded', () => {
  let feed = mergeFeed([], [msg(1), msg(2)])
  assert.deepEqual(feed.map(m => m.seq), [2, 1])
  feed = mergeFeed(feed, [msg(2), msg(3)])
  assert.deepEqual(feed.map(m => m.seq), [3, 2, 1])
  const big = mergeFeed([], Array.from({ length: MAX_FEED + 50 }, (_, i) => msg(i)))
  assert.equal(big.length, MAX_FEED)
  assert.equal(big[0].seq, MAX_FEED + 49)
})

test('payloads: utf-8 base64 decodes, binary becomes hex, JSON pretty-prints', () => {
  assert.deepEqual(payloadText(msg(1, 'plain')), { text: 'plain', binary: false })
  assert.deepEqual(payloadText(msg(1, btoa('{"a":1}'), 'base64')), { text: '{"a":1}', binary: false })
  const bin = payloadText(msg(1, btoa(String.fromCharCode(0xff, 0xfe, 0x00, 0x10)), 'base64'))
  assert.equal(bin.binary, true)
  assert.equal(bin.text, 'ff fe 00 10')
  assert.equal(prettyPayload('{"a":1}'), '{\n  "a": 1\n}')
  assert.equal(prettyPayload('not json'), 'not json')
  assert.equal(preview('a\n  b', 10), 'a b')
  assert.equal(preview('x'.repeat(300)).length, 160)
})

test('targets and errors read well', () => {
  assert.equal(describeTarget({ vhost: '/', exchange: 'orders', queue: 'orders.created' }), 'exchange orders → queue orders.created')
  assert.equal(describeTarget({ vhost: 'staging', queue: 'email.send' }), 'queue email.send (staging)')
  assert.match(tapErrorText(Object.assign(new Error('x'), { code: 'not_permitted' })), /read-only/)
  assert.match(tapErrorText(Object.assign(new Error('x'), { code: 'unsupported' })), /default exchange/)
  assert.equal(tapErrorText(new Error('boom')), 'boom')
})
