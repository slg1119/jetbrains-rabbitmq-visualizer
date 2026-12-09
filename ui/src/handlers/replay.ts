// User-initiated replay. Preserve saved encoding and AMQP properties, with bounded sequential sends.
import type { OrcaWorkerApi } from 'orca/worker'
import { createHash } from 'node:crypto'
import '../protocol-replay'
import { ApiError } from '../client'
import { MAX_PAYLOAD_BYTES, utf8Bytes, type HeaderValue } from '../actions'
import type { HandlerDeps } from './index'

export const MAX_REPLAY_MESSAGES = 1000
export const DEFAULT_REPLAY_RATE = 50
export const MAX_REPLAY_RATE = 500
const invalid = (message: string) => Object.assign(new Error(message), { code: 'invalid_params' as const })
const object = (value: unknown): value is Record<string, unknown> => !!value && typeof value === 'object' && !Array.isArray(value)
const scalarHeader = (entry: [string, unknown]): entry is [string, HeaderValue] =>
  typeof entry[1] === 'string' || typeof entry[1] === 'boolean' || typeof entry[1] === 'number'
const sleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms))

export function registerReplay(orca: OrcaWorkerApi, deps: HandlerDeps): void {
  orca.panels.handle('rmq.replay', (input, context) => {
    if (!input || typeof input.vhost !== 'string' || typeof input.exchange !== 'string' ||
        (input.routingKey !== undefined && typeof input.routingKey !== 'string')) throw invalid('Invalid replay destination.')
    if (!Array.isArray(input.messages) || input.messages.length < 1 || input.messages.length > MAX_REPLAY_MESSAGES)
      throw invalid(`Replay must contain 1–${MAX_REPLAY_MESSAGES} messages.`)
    if (input.fileName !== undefined && typeof input.fileName !== 'string') throw invalid('fileName must be a string.')
    const rate = input.ratePerSecond ?? DEFAULT_REPLAY_RATE
    if (!Number.isInteger(rate) || rate < 1 || rate > MAX_REPLAY_RATE)
      throw invalid(`ratePerSecond must be a whole number 1–${MAX_REPLAY_RATE}.`)
    const messages = input.messages.map((m, i) => {
      if (!m || typeof m.payload !== 'string' || utf8Bytes(m.payload) > MAX_PAYLOAD_BYTES ||
          (m.payloadEncoding !== 'string' && m.payloadEncoding !== 'base64') ||
          (m.routingKey !== undefined && typeof m.routingKey !== 'string') ||
          (m.properties !== undefined && !object(m.properties)) ||
          (m.headers !== undefined && !object(m.headers))) throw invalid(`Invalid replay message ${i + 1}.`)
      const routingKey = m.routingKey ?? input.routingKey ?? ''
      if ((!input.exchange || input.exchange === 'amq.default') && !routingKey)
        throw invalid(`Message ${i + 1} needs a routing key for the default exchange.`)
      const properties = { ...(m.properties ?? {}), ...(m.headers ? { headers: m.headers } : {}) }
      return { payload: m.payload, payloadEncoding: m.payloadEncoding, routingKey, properties }
    })
    return deps.mutate('Replay messages', async (_config, _password, provider) => {
      const fileName = input.fileName || 'messages.json'
      // Leave room for the hyphen and up to three digits in SQS's 128-character ID limit.
      const fileId = /^[!-~]{1,124}$/.test(fileName) ? fileName : createHash('sha256').update(fileName).digest('hex')
      let sent = 0, routed = 0, lastStart = 0
      for (const message of messages) {
        try {
          if (sent) await sleep(Math.max(0, Math.ceil(1000 / rate - (Date.now() - lastStart))))
          if (context?.signal?.aborted) throw new Error('the request was cancelled')
          lastStart = Date.now()
          const properties: Record<string, unknown> = message.properties
          const { headers, sqs } = properties
          const archivedGroup = object(sqs) && typeof sqs.messageGroupId === 'string' ? sqs.messageGroupId : undefined
          const messageGroupId = input.sqs?.messageGroupId ?? archivedGroup
          const fifo = provider.kind === 'sqs' && message.routingKey.endsWith('.fifo')
          const deduplicationId = input.sqs?.deduplicationId ?? (fifo ? `${fileId}-${sent}` : undefined)
          const answer = await provider.publish({ vhost: input.vhost, exchange: input.exchange, routingKey: message.routingKey,
            payload: message.payload, payloadEncoding: message.payloadEncoding, rawProperties: properties,
            headers: object(headers) ? Object.fromEntries(Object.entries(headers).filter(scalarHeader)) : undefined,
            sqs: input.sqs || messageGroupId !== undefined || deduplicationId !== undefined
              ? { ...input.sqs, ...(messageGroupId === undefined ? {} : { messageGroupId }), ...(deduplicationId === undefined ? {} : { deduplicationId }) }
              : undefined
          })
          sent++
          if (answer.routed) routed++
          if (sent % 50 === 0) {
            try { orca.panels.post('rmq.replay.progress', { sent, total: messages.length }) } catch { /* panel may have closed */ }
          }
        } catch (error) {
          if (!sent) throw error
          const detail = `Sent ${sent} of ${messages.length}, then: ${error instanceof Error ? error.message : String(error)}`
          if (error instanceof ApiError) throw new ApiError(detail, error.status)
          if (error instanceof Error && 'code' in error) throw Object.assign(new Error(detail), { code: error.code })
          throw new Error(detail)
        }
      }
      return { sent, routed, unrouted: sent - routed }
    })
  })
}
