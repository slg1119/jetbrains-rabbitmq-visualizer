// Short-lived AMQP consumer for stream queues only. No external dependencies.
import { createConnection, type Socket } from 'node:net'
import { connect as tlsConnect } from 'node:tls'
import {
  PROTOCOL_HEADER, FrameReader, encodeFrame, encodeMethod, decodeMethod, decodeContentHeader,
  plainStartOk, type Method, type ContentHeader, type Frame
} from './codec'
import type { StreamBrowseRequest, StreamBrowseResult, StreamMessage } from '../protocol-stream'
import type { Config } from '../model'

export type BrowseOptions = StreamBrowseRequest & {
  config: Pick<Config, 'url' | 'username' | 'amqpPort'>
  password: string
  timeoutMs?: number
}
export type BrowseDeps = { connect?: (options: { host: string; port: number; secure: boolean }) => Socket }
const openSocket: NonNullable<BrowseDeps['connect']> = ({ host, port, secure }) =>
  secure ? tlsConnect({ host, port, ...(!host.includes(':') && !/^\d+\.\d+\.\d+\.\d+$/.test(host) ? { servername: host } : {}) }) : createConnection({ host, port })

const closeFields = { replyCode: 200, replyText: 'Goodbye', classId: 0, methodId: 0 }
const jsonSafe = (value: unknown): unknown => JSON.parse(JSON.stringify(value, (_, v) => typeof v === 'bigint' ? v.toString() : v))
function payloadOf(body: Uint8Array): Pick<StreamMessage, 'payload' | 'encoding'> {
  try { return { payload: new TextDecoder('utf-8', { fatal: true }).decode(body), encoding: 'string' } }
  catch {
    let binary = ''
    for (const byte of body) binary += String.fromCharCode(byte)
    return { payload: btoa(binary), encoding: 'base64' }
  }
}

export function browseStream(options: BrowseOptions, deps: BrowseDeps = {}): Promise<StreamBrowseResult> {
  return new Promise((resolve, reject) => {
    const messages: StreamMessage[] = []
    const count = options.count ?? 50
    let nextOffset: number | null = typeof options.offset === 'number' ? options.offset : null
    let socket: Socket
    let phase: Method['kind'] = 'connection.start'
    let settled = false, disposed = false, stopping = false
    let consumerTag = ''
    let delivery: Extract<Method, { kind: 'basic.deliver' }> | undefined
    let header: ContentHeader | undefined
    let received = 0
    let chunks: Uint8Array[] = []
    let cleanup: ReturnType<typeof setTimeout> | undefined
    let heartbeat: ReturnType<typeof setInterval> | undefined
    const reader = new FrameReader()
    const result = () => ({ messages: [...messages], nextOffset })
    const dispose = () => {
      disposed = true
      clearTimeout(deadline); clearTimeout(cleanup); clearInterval(heartbeat)
      socket?.destroy()
    }
    const fail = (message: string) => {
      if (!settled) { settled = true; reject(new Error(message)) }
      dispose()
    }
    const succeed = () => {
      if (!settled) { settled = true; resolve(result()) }
    }
    const send = (channel: number, method: Method) => socket.write(encodeFrame(encodeMethod(channel, method)))
    const cancel = () => {
      stopping = true
      phase = 'basic.cancelOk'
      send(1, { kind: 'basic.cancel', consumerTag, noWait: false })
    }
    const deadline = setTimeout(() => {
      succeed()
      // Return at the deadline; allow a bounded grace period for the close handshake.
      if (phase === 'basic.deliver' || phase === 'basic.cancelOk' || phase === 'channel.closeOk' || phase === 'connection.closeOk') {
        cleanup = setTimeout(dispose, 250)
        try { if (!stopping) cancel() } catch { dispose() }
      } else dispose()
    }, options.timeoutMs ?? 5000)

    function complete() {
      if (!delivery || !header || received !== header.bodySize) return
      const body = new Uint8Array(received)
      let at = 0
      for (const chunk of chunks) { body.set(chunk, at); at += chunk.length }
      if (!stopping) {
        const raw = header.properties.headers?.['x-stream-offset']
        const offset = typeof raw === 'number' && Number.isSafeInteger(raw) && raw >= 0 ? raw : null
        messages.push({ ...payloadOf(body), offset, bytes: received, redelivered: delivery.redelivered,
          exchange: delivery.exchange, routingKey: delivery.routingKey,
          properties: jsonSafe(header.properties) as Record<string, unknown>, remaining: 0 })
        nextOffset = offset !== null && offset < Number.MAX_SAFE_INTEGER ? offset + 1 : null
      }
      const tag = delivery.deliveryTag
      delivery = undefined; header = undefined; chunks = []; received = 0
      if (stopping) return
      send(1, { kind: 'basic.ack', deliveryTag: tag, multiple: false })
      if (messages.length >= count) cancel()
    }

    function handle(frame: Frame) {
      if (disposed || frame.type === 8) return
      if (frame.type !== 1) {
        if (frame.channel !== 1 || !delivery) throw new Error('unexpected content')
        if (frame.type === 2) {
          if (header) throw new Error('duplicate header')
          header = decodeContentHeader(frame)
          if (typeof header.bodySize !== 'number') throw new Error('oversized body')
        } else {
          if (!header) throw new Error('missing header')
          received += frame.payload.length
          if (received > Number(header.bodySize)) throw new Error('oversized body')
          chunks.push(frame.payload)
        }
        complete()
        return
      }
      const method = decodeMethod(frame)
      if (method.kind === 'connection.close' || method.kind === 'channel.close') {
        // Broker-supplied text is untrusted and may echo credentials. Report only wire identifiers.
        send(frame.channel, { kind: method.kind === 'connection.close' ? 'connection.closeOk' : 'channel.closeOk' })
        fail(`AMQP broker closed ${method.kind === 'connection.close' ? 'connection' : 'channel'} (code ${method.replyCode}, class ${method.classId}, method ${method.methodId}).`)
        return
      }
      if (method.kind === 'basic.deliver' && stopping && phase === 'basic.cancelOk') {
        delivery = method
        return
      }
      if (method.kind !== phase) throw new Error('unexpected method')
      switch (method.kind) {
        case 'connection.start':
          if (!method.mechanisms.split(' ').includes('PLAIN')) { fail('AMQP broker does not support PLAIN authentication.'); return }
          phase = 'connection.tune'
          send(0, plainStartOk(options.config.username, options.password))
          break
        case 'connection.tune':
          phase = 'connection.openOk'
          send(0, { kind: 'connection.tuneOk', channelMax: method.channelMax, frameMax: method.frameMax, heartbeat: method.heartbeat })
          if (method.heartbeat) heartbeat = setInterval(() => {
            try { socket.write(encodeFrame({ type: 8, channel: 0, payload: new Uint8Array() })) } catch { fail('AMQP heartbeat failed.') }
          }, method.heartbeat * 500)
          send(0, { kind: 'connection.open', vhost: options.vhost || '/' })
          break
        case 'connection.openOk': phase = 'channel.openOk'; send(1, { kind: 'channel.open' }); break
        case 'channel.openOk': phase = 'basic.qosOk'; send(1, { kind: 'basic.qos', prefetchSize: 0, prefetchCount: count, global: false }); break
        case 'basic.qosOk':
          phase = 'basic.consumeOk'
          send(1, { kind: 'basic.consume', queue: options.queue, consumerTag: 'orca-stream-browse', noLocal: false, noAck: false, exclusive: false, noWait: false,
            arguments: { 'x-stream-offset': typeof options.offset === 'object' ? { kind: 'timestamp', value: options.offset.timestamp } : options.offset } })
          break
        case 'basic.consumeOk': consumerTag = method.consumerTag; phase = 'basic.deliver'; break
        case 'basic.deliver': if (delivery) throw new Error('overlapping delivery'); delivery = method; break
        case 'basic.cancelOk': phase = 'channel.closeOk'; send(1, { kind: 'channel.close', ...closeFields }); break
        case 'channel.closeOk': phase = 'connection.closeOk'; send(0, { kind: 'connection.close', ...closeFields }); break
        case 'connection.closeOk': succeed(); dispose(); break
      }
    }

    try {
      const url = new URL(options.config.url)
      const port = options.config.amqpPort ?? 5672
      if (!Number.isInteger(port) || port < 1 || port > 65535 || !Number.isInteger(count) || count < 1 || count > 200) {
        fail('Invalid AMQP port or browse count.'); return
      }
      const secure = url.protocol === 'https:' && port === 5671
      socket = (deps.connect ?? openSocket)({ host: url.hostname.replace(/^\[|\]$/g, ''), port, secure })
      socket.on('error', () => fail('AMQP socket connection failed.'))
      socket.on('close', () => { if (!disposed) fail(phase === 'connection.tune' || phase === 'connection.openOk' ? 'RabbitMQ closed the AMQP connection during login: check the username and password, and that the user may access this vhost.' : 'AMQP socket closed unexpectedly.') })
      socket.on('data', chunk => {
        try { for (const frame of reader.push(chunk)) handle(frame) }
        catch { fail('Invalid or unexpected AMQP broker response.') }
      })
      socket.on(secure ? 'secureConnect' : 'connect', () => {
        try { socket.write(PROTOCOL_HEADER) } catch { fail('AMQP protocol handshake failed.') }
      })
    } catch { fail('Could not open AMQP socket. Check the broker host and AMQP port.') }
  })
}
