import { assert, test } from 'orca/testing'
import { browseStream, type BrowseDeps } from './client'
import type { Socket } from 'node:net'
import { encodeMethod, encodeFrame, decodeFrame, decodeMethod, encodeContentHeader, bodyFrame, type Method, type Frame } from './codec'

function broker(mode: 'full' | 'partial' | 'error') {
  const methods: Method[] = []
  const listeners = new Map<string, (...args: never[]) => void>()
  let destroyed = false
  let acked = 0
  const emit = (event: string, ...args: unknown[]) => listeners.get(event)?.(...args as never[])
  const frames = (...frames: Frame[]) => queueMicrotask(() => {
    if (!destroyed) for (const frame of frames) emit('data', encodeFrame(frame))
  })
  const reply = (channel: number, method: Method) => frames(encodeMethod(channel, method))
  const deliver = (i: number) => frames(
    encodeMethod(1, { kind: 'basic.deliver', consumerTag: 'browser', deliveryTag: i, redelivered: false, exchange: 'shop.events', routingKey: 'orders.created' }),
    encodeContentHeader(1, { bodySize: 4, properties: { headers: { 'x-stream-offset': 10 + i }, content_type: 'text/plain' } }),
    bodyFrame(1, Uint8Array.of(115, 104)), bodyFrame(1, Uint8Array.of(111, 112))
  )
  const connect: NonNullable<BrowseDeps['connect']> = options => {
    assert.deepEqual(options, { host: 'shop.example', port: 5671, secure: true })
    queueMicrotask(() => emit('secureConnect'))
    return {
      on(event: string, listener: (...args: never[]) => void) { listeners.set(event, listener); return this },
      write(bytes: Uint8Array) {
        if (bytes[0] === 65) {
          reply(0, { kind: 'connection.start', versionMajor: 0, versionMinor: 9, mechanisms: 'PLAIN', locales: 'en_US', serverProperties: {} })
          return true
        }
        const method = decodeMethod(decodeFrame(bytes))
        methods.push(method)
        switch (method.kind) {
          case 'connection.startOk':
            if (mode === 'error') reply(0, { kind: 'connection.close', replyCode: 403, replyText: 'fictional-password', classId: 10, methodId: 11 })
            else reply(0, { kind: 'connection.tune', channelMax: 10, frameMax: 131072, heartbeat: 0 })
            break
          case 'connection.open': reply(0, { kind: 'connection.openOk' }); break
          case 'channel.open': reply(1, { kind: 'channel.openOk' }); break
          case 'basic.qos': reply(1, { kind: 'basic.qosOk' }); break
          case 'basic.consume':
            reply(1, { kind: 'basic.consumeOk', consumerTag: 'browser' })
            deliver(1)
            if (mode === 'full') deliver(2)
            break
          case 'basic.ack': acked++; break
          case 'basic.cancel': reply(1, { kind: 'basic.cancelOk', consumerTag: 'browser' }); break
          case 'channel.close': reply(1, { kind: 'channel.closeOk' }); break
          case 'connection.close': reply(0, { kind: 'connection.closeOk' }); break
        }
        return true
      },
      destroy() { destroyed = true; return this }
    } as unknown as Socket
  }
  return { connect, methods, get acked() { return acked }, get destroyed() { return destroyed } }
}
const options = { config: { url: 'https://shop.example:15671', amqpPort: 5671, username: 'shop' }, password: 'fictional-password', queue: 'orders', vhost: '/', offset: { timestamp: 123 }, count: 2 }

test('stream browse handshakes, consumes with offset, assembles and acks deliveries, closes', async () => {
  const fake = broker('full')
  const result = await browseStream(options, fake)
  assert.deepEqual(result.messages.map(m => [m.payload, m.offset]), [['shop', 11], ['shop', 12]])
  assert.equal(result.nextOffset, 13)
  assert.equal(fake.acked, 2)
  assert.equal(fake.destroyed, true)
  assert.deepEqual(fake.methods.map(m => m.kind), ['connection.startOk', 'connection.tuneOk', 'connection.open', 'channel.open', 'basic.qos', 'basic.consume', 'basic.ack', 'basic.ack', 'basic.cancel', 'channel.close', 'connection.close'])
  assert.deepEqual(fake.methods.find(m => m.kind === 'basic.qos'), { kind: 'basic.qos', prefetchSize: 0, prefetchCount: 2, global: false })
  const consume = fake.methods.find(m => m.kind === 'basic.consume')
  assert.equal(consume?.noAck, false)
  assert.deepEqual(consume?.arguments, { 'x-stream-offset': { kind: 'timestamp', value: 123 } })
})

test('stream browse reports broker close code without echoing broker-supplied password', async () => {
  const fake = broker('error')
  await assert.rejects(() => browseStream(options, fake), (e: unknown) => e instanceof Error && /code 403/.test(e.message) && !e.message.includes(options.password))
  assert.equal(fake.destroyed, true)
  assert.equal(fake.methods.at(-1)?.kind, 'connection.closeOk')
})

test('stream browse timeout returns completed partial deliveries and cancels', async () => {
  const fake = broker('partial')
  const result = await browseStream({ ...options, timeoutMs: 30 }, fake)
  assert.equal(result.messages.length, 1)
  assert.equal(result.nextOffset, 12)
  assert.equal(fake.acked, 1)
  await new Promise(resolve => setTimeout(resolve, 10))
  assert.equal(fake.destroyed, true)
  assert.ok(fake.methods.some(m => m.kind === 'basic.cancel'))
})
