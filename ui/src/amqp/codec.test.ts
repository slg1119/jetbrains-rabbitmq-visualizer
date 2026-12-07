import { assert, test } from 'orca/testing'
import {
  PROTOCOL_HEADER, FRAME_END, FrameReader, encodeFrame, decodeFrame, encodeTable, decodeTable,
  encodeMethod, decodeMethod, plainStartOk, encodeContentHeader, decodeContentHeader, bodyFrame, decodeBody,
  type Method, type FieldTable, type ContentHeader
} from './codec'

const bytes = (...parts: Uint8Array[]): Uint8Array => {
  const out = new Uint8Array(parts.reduce((sum, p) => sum + p.length, 0))
  let at = 0
  for (const p of parts) { out.set(p, at); at += p.length }
  return out
}
const wire = (method: Method) => encodeFrame(encodeMethod(method.kind.startsWith('connection.') ? 0 : 1, method))

test('protocol and frame header follow the wire format', () => {
  assert.deepEqual([...PROTOCOL_HEADER], [65, 77, 81, 80, 0, 0, 9, 1])
  const body = bodyFrame(3, Uint8Array.of(1, 2, 3))
  assert.deepEqual([...encodeFrame(body)], [3, 0, 3, 0, 0, 0, 3, 1, 2, 3, FRAME_END])
  assert.deepEqual(decodeFrame(encodeFrame(body)), body)
  assert.deepEqual(decodeFrame(Uint8Array.of(8, 0, 0, 0, 0, 0, 0, FRAME_END)), { type: 8, channel: 0, payload: new Uint8Array() })
})

test('nested field tables, arrays, timestamps, decimals and int64 values round trip', () => {
  const table: FieldTable = {
    name: 'orders', small: -12, large: 0x100000000, huge: 9007199254740993n,
    enabled: true, missing: null, nested: { list: [1, 'email', false, { sub: 'created' }] },
    stamp: { kind: 'timestamp', value: 1767225600 }, decimal: { kind: 'decimal', scale: 2, value: -1234 },
    short: { kind: 'shortString', value: 'shop' }, data: Uint8Array.of(0, 255), fraction: 1.25
  }
  assert.deepEqual(decodeTable(encodeTable(table)), table)
  assert.deepEqual([...encodeTable({ n: 1 })], [0, 0, 0, 7, 1, 110, 73, 0, 0, 0, 1])
  assert.deepEqual(decodeTable(encodeTable({ n: 42n })), { n: 42 })
})

const close = { replyCode: 200, replyText: 'OK', classId: 0, methodId: 0 }
const tune = { channelMax: 64, frameMax: 131072, heartbeat: 30 }
const methods: Method[] = [
  { kind: 'connection.start', versionMajor: 0, versionMinor: 9, serverProperties: { product: 'Fictional broker', capabilities: { consumer_cancel_notify: true } }, mechanisms: 'PLAIN', locales: 'en_US' },
  plainStartOk('shop', 'fictional-pass', { product: 'test' }),
  { kind: 'connection.tune', ...tune }, { kind: 'connection.tuneOk', ...tune },
  { kind: 'connection.open', vhost: '/shop' }, { kind: 'connection.openOk' },
  { kind: 'connection.close', ...close }, { kind: 'connection.closeOk' },
  { kind: 'channel.open' }, { kind: 'channel.openOk' }, { kind: 'channel.close', ...close }, { kind: 'channel.closeOk' },
  { kind: 'basic.qos', prefetchSize: 0, prefetchCount: 20, global: false }, { kind: 'basic.qosOk' },
  { kind: 'basic.consume', queue: 'orders.stream', consumerTag: 'shop', noLocal: false, noAck: false, exclusive: true, noWait: false, arguments: { 'x-stream-offset': 'first' } },
  { kind: 'basic.consumeOk', consumerTag: 'shop' },
  { kind: 'basic.cancel', consumerTag: 'shop', noWait: true },
  { kind: 'basic.cancelOk', consumerTag: 'shop' },
  { kind: 'basic.deliver', consumerTag: 'shop', deliveryTag: 9007199254740993n, redelivered: true, exchange: 'orders', routingKey: 'created' },
  { kind: 'basic.ack', deliveryTag: 123, multiple: true }
]
for (const method of methods) test(`${method.kind} round trips`, () => {
  assert.deepEqual(decodeMethod(decodeFrame(wire(method))), method)
})

test('PLAIN credentials use NUL-separated bytes and error does not echo them', () => {
  const method = plainStartOk('shop', 'fictional-pass')
  assert.equal(method.kind, 'connection.startOk')
  if (method.kind === 'connection.startOk') assert.deepEqual(method.response, new TextEncoder().encode('\0shop\0fictional-pass'))
  assert.throws(() => plainStartOk('shop', 'fictional\0pass'), /^Error: AMQP codec: PLAIN credentials cannot contain NUL$/)
})

const header: ContentHeader = { bodySize: 6, properties: {
  content_type: 'application/json', content_encoding: 'utf-8', headers: { nested: { count: 2 } },
  delivery_mode: 2, priority: 4, correlation_id: 'cor-1', reply_to: 'orders.reply', expiration: '1000',
  message_id: 'order-1', timestamp: 1767225600, type: 'created', user_id: 'shop', app_id: 'checkout'
} }
test('content header flags and all basic properties round trip', () => {
  assert.deepEqual(decodeContentHeader(decodeFrame(encodeFrame(encodeContentHeader(1, header)))), header)
  assert.deepEqual([...encodeContentHeader(1, { bodySize: 1, properties: { priority: 5 } }).payload],
    [0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 8, 0, 5])
})

test('streaming frame reader yields Deliver, header and two body frames across odd boundaries', () => {
  const deliver = methods.find(m => m.kind === 'basic.deliver')!
  const frameBytes = bytes(wire(deliver), encodeFrame(encodeContentHeader(1, header)),
    encodeFrame(bodyFrame(1, Uint8Array.of(1, 2, 3))), encodeFrame(bodyFrame(1, Uint8Array.of(4, 5, 6))))
  const reader = new FrameReader(), frames = []
  for (let i = 0; i < frameBytes.length; i += 5) frames.push(...reader.push(frameBytes.subarray(i, i + 5)))
  assert.equal(frames.length, 4)
  assert.deepEqual(decodeMethod(frames[0]), deliver)
  assert.deepEqual(decodeContentHeader(frames[1]), header)
  assert.deepEqual(bytes(decodeBody(frames[2]), decodeBody(frames[3])), Uint8Array.of(1, 2, 3, 4, 5, 6))
  assert.equal(reader.pendingBytes, 0)
  reader.finish()
})

test('garbage, oversized and truncated frames and tables fail clearly', () => {
  const frame = encodeFrame(bodyFrame(1, Uint8Array.of(1)))
  frame[frame.length - 1] = 0
  assert.throws(() => decodeFrame(frame), /invalid frame end/)
  assert.throws(() => new FrameReader().push(Uint8Array.of(9, 0, 1, 0, 0, 0, 0)), /unknown frame type/)
  assert.throws(() => new FrameReader(10).push(Uint8Array.of(3, 0, 1, 0, 0, 0, 11)), /maximum payload/)
  const reader = new FrameReader()
  reader.push(frame.subarray(0, 2))
  assert.throws(() => reader.finish(), /truncated final frame/)
  assert.throws(() => decodeTable(Uint8Array.of(0, 0, 0, 2, 1, 65)), /truncated field/)
  assert.throws(() => decodeTable(Uint8Array.of(0, 0, 0, 3, 1, 65, 63)), /unsupported field table type/)
})
