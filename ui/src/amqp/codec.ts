// Pure AMQP 0-9-1 binary codec. No sockets, logging or host dependencies.
// Integers are big endian; int64 values outside JS's safe range remain bigint.
export const PROTOCOL_HEADER = Uint8Array.of(65, 77, 81, 80, 0, 0, 9, 1)
export const FRAME_END = 0xce
export const DEFAULT_MAX_FRAME_PAYLOAD = 16 * 1024 * 1024
export type FrameType = 1 | 2 | 3 | 8
export type Frame = { type: FrameType; channel: number; payload: Uint8Array }
export type Timestamp = { kind: 'timestamp'; value: number | bigint }
export type Decimal = { kind: 'decimal'; scale: number; value: number }
export type ShortString = { kind: 'shortString'; value: string }
export type FieldValue = string | number | bigint | boolean | null | Uint8Array | FieldTable | FieldValue[] | Timestamp | Decimal | ShortString
export type FieldTable = { [name: string]: FieldValue }

const utf8 = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: true })
const fail = (message: string): never => { throw new Error('AMQP codec: ' + message) }
const safe64 = (value: bigint): number | bigint => value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value
const integer = (v: number, min: number, max: number): number => {
  if (!Number.isInteger(v) || v < min || v > max) return fail('integer outside wire field range')
  return v
}
const big = (v: bigint | number, signed: boolean): bigint => {
  if (typeof v === 'number' && !Number.isSafeInteger(v)) return fail('64-bit integer requires a safe number or bigint')
  const n = BigInt(v)
  if (n < (signed ? -(1n << 63n) : 0n) || n > (signed ? (1n << 63n) - 1n : (1n << 64n) - 1n))
    return fail('64-bit integer outside wire field range')
  return n
}

class Writer {
  private chunks: Uint8Array[] = []
  private size = 0
  bytes(value: Uint8Array): void { this.chunks.push(value); this.size += value.length }
  private number(size: number, set: (view: DataView) => void): void {
    const b = new Uint8Array(size); set(new DataView(b.buffer)); this.bytes(b)
  }
  u8(v: number): void { this.number(1, d => d.setUint8(0, integer(v, 0, 255))) }
  u16(v: number): void { this.number(2, d => d.setUint16(0, integer(v, 0, 65535))) }
  u32(v: number): void { this.number(4, d => d.setUint32(0, integer(v, 0, 0xffffffff))) }
  i32(v: number): void { this.number(4, d => d.setInt32(0, integer(v, -0x80000000, 0x7fffffff))) }
  u64(v: number | bigint): void { this.number(8, d => d.setBigUint64(0, big(v, false))) }
  i64(v: number | bigint): void { this.number(8, d => d.setBigInt64(0, big(v, true))) }
  double(v: number): void { this.number(8, d => d.setFloat64(0, v)) }
  short(v: string): void { const b = utf8.encode(v); this.u8(b.length); this.bytes(b) }
  long(v: string | Uint8Array): void { const b = typeof v === 'string' ? utf8.encode(v) : v; this.u32(b.length); this.bytes(b) }
  finish(): Uint8Array {
    const out = new Uint8Array(this.size)
    let at = 0
    for (const chunk of this.chunks) { out.set(chunk, at); at += chunk.length }
    return out
  }
}

class Reader {
  private at = 0
  private view: DataView
  constructor(private data: Uint8Array) { this.view = new DataView(data.buffer, data.byteOffset, data.byteLength) }
  get remaining(): number { return this.data.length - this.at }
  private take(n: number): number {
    if (!Number.isSafeInteger(n) || n < 0 || n > this.remaining) return fail('truncated field')
    const at = this.at; this.at += n; return at
  }
  bytes(n: number): Uint8Array { const at = this.take(n); return this.data.slice(at, at + n) }
  u8(): number { return this.view.getUint8(this.take(1)) }
  u16(): number { return this.view.getUint16(this.take(2)) }
  u32(): number { return this.view.getUint32(this.take(4)) }
  i32(): number { return this.view.getInt32(this.take(4)) }
  i8(): number { return this.view.getInt8(this.take(1)) }
  i16(): number { return this.view.getInt16(this.take(2)) }
  u64(): number | bigint { return safe64(this.view.getBigUint64(this.take(8))) }
  i64(): number | bigint { return safe64(this.view.getBigInt64(this.take(8))) }
  float(): number { return this.view.getFloat32(this.take(4)) }
  double(): number { return this.view.getFloat64(this.take(8)) }
  text(n: number): string {
    const b = this.bytes(n)
    try { return decoder.decode(b) } catch { return fail('invalid UTF-8 string') }
  }
  short(): string { return this.text(this.u8()) }
  long(): string { return this.text(this.u32()) }
  longBytes(): Uint8Array { return this.bytes(this.u32()) }
  done(): void { if (this.remaining !== 0) fail('unexpected trailing bytes') }
}

const FRAME_TYPES = new Set<number>([1, 2, 3, 8])
function checkFrame(type: number, channel: number, size: number): asserts type is FrameType {
  if (!FRAME_TYPES.has(type)) fail('unknown frame type')
  if (type === 8 && (channel !== 0 || size !== 0)) fail('invalid heartbeat frame')
  if ((type === 2 || type === 3) && channel === 0) fail('content frame on channel zero')
}
export function encodeFrame(frame: Frame): Uint8Array {
  checkFrame(frame.type, frame.channel, frame.payload.length)
  const w = new Writer()
  w.u8(frame.type); w.u16(frame.channel); w.u32(frame.payload.length)
  w.bytes(frame.payload); w.u8(FRAME_END); return w.finish()
}
export function decodeFrame(bytes: Uint8Array): Frame {
  const r = new Reader(bytes)
  const type = r.u8(), channel = r.u16(), size = r.u32()
  checkFrame(type, channel, size)
  const payload = r.bytes(size)
  if (r.u8() !== FRAME_END) fail('invalid frame end')
  r.done()
  return { type, channel, payload }
}

/** Incremental frame reader; rejects oversized payloads as soon as their header is available. */
export class FrameReader {
  private buffer = new Uint8Array(0)
  constructor(private maxPayload = DEFAULT_MAX_FRAME_PAYLOAD) {
    integer(maxPayload, 1, 0xffffffff)
  }
  push(chunk: Uint8Array): Frame[] {
    const input = new Uint8Array(this.buffer.length + chunk.length)
    input.set(this.buffer); input.set(chunk, this.buffer.length)
    const frames: Frame[] = []
    let at = 0
    try {
      while (input.length - at >= 7) {
        const view = new DataView(input.buffer, input.byteOffset + at, 7)
        const type = view.getUint8(0), channel = view.getUint16(1), size = view.getUint32(3)
        checkFrame(type, channel, size)
        if (size > this.maxPayload) fail('frame exceeds maximum payload')
        const end = at + 8 + size
        if (end > input.length) break
        frames.push(decodeFrame(input.subarray(at, end)))
        at = end
      }
      this.buffer = input.slice(at)
      return frames
    } catch (error) {
      this.buffer = new Uint8Array(0)
      throw error
    }
  }
  get pendingBytes(): number { return this.buffer.length }
  finish(): void { if (this.buffer.length !== 0) fail('truncated final frame') }
}

const MAX_DEPTH = 32
const tag = (w: Writer, t: string) => w.u8(t.charCodeAt(0))
function checkDepth(depth: number): void { if (depth > MAX_DEPTH) fail('field table nesting too deep') }
function tagged(value: FieldValue): value is Timestamp | Decimal | ShortString {
  return !!value && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Uint8Array) &&
    ((value.kind === 'timestamp' && (typeof value.value === 'number' || typeof value.value === 'bigint')) ||
     (value.kind === 'decimal' && typeof value.scale === 'number' && typeof value.value === 'number') ||
     (value.kind === 'shortString' && typeof value.value === 'string'))
}
function writeTable(w: Writer, table: FieldTable, depth: number): void {
  checkDepth(depth)
  const body = new Writer()
  for (const key of Object.keys(table)) { body.short(key); writeValue(body, table[key], depth + 1) }
  w.long(body.finish())
}
function writeValue(w: Writer, value: FieldValue, depth: number): void {
  checkDepth(depth)
  if (value === null) tag(w, 'V')
  else if (typeof value === 'string') { tag(w, 'S'); w.long(value) }
  else if (typeof value === 'boolean') { tag(w, 't'); w.u8(value ? 1 : 0) }
  else if (typeof value === 'bigint') { tag(w, 'l'); w.i64(value) }
  else if (typeof value === 'number') {
    if (!Number.isFinite(value)) fail('non-finite field number')
    if (!Number.isInteger(value)) { tag(w, 'd'); w.double(value) }
    else if (value >= -0x80000000 && value <= 0x7fffffff) { tag(w, 'I'); w.i32(value) }
    else { tag(w, 'l'); w.i64(value) }
  } else if (value instanceof Uint8Array) { tag(w, 'x'); w.long(value) }
  else if (Array.isArray(value)) {
    tag(w, 'A'); const body = new Writer()
    for (const item of value) writeValue(body, item, depth + 1)
    w.long(body.finish())
  } else if (tagged(value)) {
    switch (value.kind) {
      case 'timestamp': tag(w, 'T'); w.u64(value.value); break
      case 'decimal': tag(w, 'D'); w.u8(value.scale); w.i32(value.value); break
      case 'shortString': tag(w, 's'); w.short(value.value); break
    }
  } else if (value && typeof value === 'object') { tag(w, 'F'); writeTable(w, value, depth) }
  else fail('unsupported field value')
}
function readTable(r: Reader, depth: number): FieldTable {
  checkDepth(depth)
  const body = new Reader(r.longBytes())
  const entries: [string, FieldValue][] = []
  while (body.remaining) entries.push([body.short(), readValue(body, depth + 1)])
  return Object.fromEntries(entries)
}
function readValue(r: Reader, depth: number): FieldValue {
  checkDepth(depth)
  switch (String.fromCharCode(r.u8())) {
    case 'V': return null
    case 'S': return r.long()
    case 's': return { kind: 'shortString', value: r.short() }
    case 't': { const n = r.u8(); if (n > 1) fail('invalid boolean field'); return n === 1 }
    case 'I': return r.i32()
    case 'l': return r.i64()
    case 'T': return { kind: 'timestamp', value: r.u64() }
    case 'D': return { kind: 'decimal', scale: r.u8(), value: r.i32() }
    case 'F': return readTable(r, depth)
    case 'A': {
      const body = new Reader(r.longBytes()), values: FieldValue[] = []
      while (body.remaining) values.push(readValue(body, depth + 1))
      return values
    }
    case 'x': return r.longBytes()
    case 'b': return r.i8()
    case 'B': return r.u8()
    case 'u': return r.u16()
    case 'U': return r.i16()
    case 'i': return r.u32()
    case 'f': return r.float()
    case 'd': return r.double()
    default: return fail('unsupported field table type')
  }
}
export function encodeTable(table: FieldTable): Uint8Array {
  const w = new Writer(); writeTable(w, table, 0); return w.finish()
}
export function decodeTable(bytes: Uint8Array): FieldTable {
  const r = new Reader(bytes), table = readTable(r, 0); r.done(); return table
}

export type CloseFields = { replyCode: number; replyText: string; classId: number; methodId: number }
export type TuneFields = { channelMax: number; frameMax: number; heartbeat: number }
export type Method =
  | { kind: 'connection.start'; versionMajor: number; versionMinor: number; serverProperties: FieldTable; mechanisms: string; locales: string }
  | { kind: 'connection.startOk'; clientProperties: FieldTable; mechanism: string; response: Uint8Array; locale: string }
  | ({ kind: 'connection.tune' | 'connection.tuneOk' } & TuneFields)
  | { kind: 'connection.open'; vhost: string }
  | { kind: 'connection.openOk' }
  | ({ kind: 'connection.close' | 'channel.close' } & CloseFields)
  | { kind: 'connection.closeOk' | 'channel.open' | 'channel.openOk' | 'channel.closeOk' }
  | { kind: 'basic.qos'; prefetchSize: number; prefetchCount: number; global: boolean }
  | { kind: 'basic.qosOk' }
  | { kind: 'basic.consume'; queue: string; consumerTag: string; noLocal: boolean; noAck: boolean; exclusive: boolean; noWait: boolean; arguments: FieldTable }
  | { kind: 'basic.consumeOk' | 'basic.cancelOk'; consumerTag: string }
  | { kind: 'basic.cancel'; consumerTag: string; noWait: boolean }
  | { kind: 'basic.deliver'; consumerTag: string; deliveryTag: number | bigint; redelivered: boolean; exchange: string; routingKey: string }
  | { kind: 'basic.ack'; deliveryTag: number | bigint; multiple: boolean }

const ids: Record<Method['kind'], [number, number]> = {
  'connection.start': [10, 10], 'connection.startOk': [10, 11],
  'connection.tune': [10, 30], 'connection.tuneOk': [10, 31],
  'connection.open': [10, 40], 'connection.openOk': [10, 41],
  'connection.close': [10, 50], 'connection.closeOk': [10, 51],
  'channel.open': [20, 10], 'channel.openOk': [20, 11],
  'channel.close': [20, 40], 'channel.closeOk': [20, 41],
  'basic.qos': [60, 10], 'basic.qosOk': [60, 11],
  'basic.consume': [60, 20], 'basic.consumeOk': [60, 21],
  'basic.cancel': [60, 30], 'basic.cancelOk': [60, 31],
  'basic.deliver': [60, 60], 'basic.ack': [60, 80]
}

/** Build PLAIN authentication bytes without emitting credentials into error messages. */
export function plainStartOk(username: string, password: string, clientProperties: FieldTable = {}, locale = 'en_US'): Method {
  if (username.includes('\0') || password.includes('\0')) fail('PLAIN credentials cannot contain NUL')
  return { kind: 'connection.startOk', clientProperties, mechanism: 'PLAIN', response: utf8.encode('\0' + username + '\0' + password), locale }
}
const bits = (...values: boolean[]) => values.reduce((mask, value, i) => mask | (value ? 1 << i : 0), 0)
const bit = (mask: number, i: number) => (mask & (1 << i)) !== 0

export function encodeMethod(channel: number, method: Method): Frame {
  const w = new Writer(), id = ids[method.kind]
  if (!id) return fail('unsupported method')
  if ((id[0] === 10) !== (channel === 0)) fail('invalid method channel')
  w.u16(id[0]); w.u16(id[1])
  switch (method.kind) {
    case 'connection.start':
      w.u8(method.versionMajor); w.u8(method.versionMinor); writeTable(w, method.serverProperties, 0); w.long(method.mechanisms); w.long(method.locales); break
    case 'connection.startOk':
      writeTable(w, method.clientProperties, 0); w.short(method.mechanism); w.long(method.response); w.short(method.locale); break
    case 'connection.tune': case 'connection.tuneOk':
      w.u16(method.channelMax); w.u32(method.frameMax); w.u16(method.heartbeat); break
    case 'connection.open': w.short(method.vhost); w.short(''); w.u8(0); break
    case 'connection.openOk': case 'channel.open': w.short(''); break
    case 'channel.openOk': w.long(''); break
    case 'connection.close': case 'channel.close':
      w.u16(method.replyCode); w.short(method.replyText); w.u16(method.classId); w.u16(method.methodId); break
    case 'connection.closeOk': case 'channel.closeOk': case 'basic.qosOk': break
    case 'basic.qos': w.u32(method.prefetchSize); w.u16(method.prefetchCount); w.u8(bits(method.global)); break
    case 'basic.consume':
      w.u16(0); w.short(method.queue); w.short(method.consumerTag); w.u8(bits(method.noLocal, method.noAck, method.exclusive, method.noWait)); writeTable(w, method.arguments, 0); break
    case 'basic.consumeOk': case 'basic.cancelOk': w.short(method.consumerTag); break
    case 'basic.cancel': w.short(method.consumerTag); w.u8(bits(method.noWait)); break
    case 'basic.deliver':
      w.short(method.consumerTag); w.u64(method.deliveryTag); w.u8(bits(method.redelivered)); w.short(method.exchange); w.short(method.routingKey); break
    case 'basic.ack': w.u64(method.deliveryTag); w.u8(bits(method.multiple)); break
  }
  return { type: 1, channel, payload: w.finish() }
}

export function decodeMethod(frame: Frame): Method {
  if (frame.type !== 1) return fail('expected method frame')
  const r = new Reader(frame.payload), classId = r.u16(), methodId = r.u16()
  if ((classId === 10) !== (frame.channel === 0)) fail('invalid method channel')
  const kind = (Object.keys(ids) as Method['kind'][]).find(k => ids[k][0] === classId && ids[k][1] === methodId)
  let method: Method
  switch (kind) {
    case 'connection.start': method = { kind, versionMajor: r.u8(), versionMinor: r.u8(), serverProperties: readTable(r, 0), mechanisms: r.long(), locales: r.long() }; break
    case 'connection.startOk': method = { kind, clientProperties: readTable(r, 0), mechanism: r.short(), response: r.longBytes(), locale: r.short() }; break
    case 'connection.tune': case 'connection.tuneOk': method = { kind, channelMax: r.u16(), frameMax: r.u32(), heartbeat: r.u16() }; break
    case 'connection.open': { const vhost = r.short(); r.short(); r.u8(); method = { kind, vhost }; break }
    case 'connection.openOk': case 'channel.open': r.short(); method = { kind }; break
    case 'channel.openOk': r.longBytes(); method = { kind }; break
    case 'connection.close': case 'channel.close': method = { kind, replyCode: r.u16(), replyText: r.short(), classId: r.u16(), methodId: r.u16() }; break
    case 'connection.closeOk': case 'channel.closeOk': case 'basic.qosOk': method = { kind }; break
    case 'basic.qos': method = { kind, prefetchSize: r.u32(), prefetchCount: r.u16(), global: bit(r.u8(), 0) }; break
    case 'basic.consume': {
      r.u16(); const queue = r.short(), consumerTag = r.short(), flags = r.u8()
      method = { kind, queue, consumerTag, noLocal: bit(flags, 0), noAck: bit(flags, 1), exclusive: bit(flags, 2), noWait: bit(flags, 3), arguments: readTable(r, 0) }; break
    }
    case 'basic.consumeOk': case 'basic.cancelOk': method = { kind, consumerTag: r.short() }; break
    case 'basic.cancel': method = { kind, consumerTag: r.short(), noWait: bit(r.u8(), 0) }; break
    case 'basic.deliver': method = { kind, consumerTag: r.short(), deliveryTag: r.u64(), redelivered: bit(r.u8(), 0), exchange: r.short(), routingKey: r.short() }; break
    case 'basic.ack': method = { kind, deliveryTag: r.u64(), multiple: bit(r.u8(), 0) }; break
    default: return fail('unsupported method')
  }
  r.done()
  return method
}

export type ContentProperties = {
  content_type?: string; content_encoding?: string; headers?: FieldTable; delivery_mode?: number; priority?: number
  correlation_id?: string; reply_to?: string; expiration?: string; message_id?: string; timestamp?: number | bigint
  type?: string; user_id?: string; app_id?: string
}
export type ContentHeader = { bodySize: number | bigint; properties: ContentProperties }
const propertyNames = ['content_type', 'content_encoding', 'headers', 'delivery_mode', 'priority', 'correlation_id',
  'reply_to', 'expiration', 'message_id', 'timestamp', 'type', 'user_id', 'app_id'] as const

export function encodeContentHeader(channel: number, header: ContentHeader): Frame {
  if (!channel) fail('content frame on channel zero')
  const w = new Writer(), properties = header.properties
  w.u16(60); w.u16(0); w.u64(header.bodySize)
  let flags = 0
  propertyNames.forEach((key, i) => { if (properties[key] !== undefined) flags |= 1 << (15 - i) })
  w.u16(flags)
  for (const key of propertyNames) {
    const value = properties[key]
    if (value === undefined) continue
    if (key === 'headers') writeTable(w, value as FieldTable, 0)
    else if (key === 'delivery_mode' || key === 'priority') w.u8(value as number)
    else if (key === 'timestamp') w.u64(value as number | bigint)
    else w.short(value as string)
  }
  return { type: 2, channel, payload: w.finish() }
}
export function decodeContentHeader(frame: Frame): ContentHeader {
  if (frame.type !== 2 || !frame.channel) return fail('expected content header frame')
  const r = new Reader(frame.payload)
  if (r.u16() !== 60 || r.u16() !== 0) fail('invalid basic content header')
  const bodySize = r.u64(), flags = r.u16()
  if (flags & 7) fail('unsupported content property flags')
  const entries: [string, unknown][] = []
  propertyNames.forEach((key, i) => {
    if (!(flags & (1 << (15 - i)))) return
    const value = key === 'headers' ? readTable(r, 0)
      : key === 'delivery_mode' || key === 'priority' ? r.u8()
      : key === 'timestamp' ? r.u64() : r.short()
    entries.push([key, value])
  })
  r.done()
  return { bodySize, properties: Object.fromEntries(entries) }
}
export function bodyFrame(channel: number, payload: Uint8Array): Frame {
  if (!channel) fail('content frame on channel zero')
  return { type: 3, channel, payload }
}
export function decodeBody(frame: Frame): Uint8Array {
  if (frame.type !== 3 || !frame.channel) return fail('expected content body frame')
  return frame.payload
}
