import type { OrcaWorkerApi } from 'orca/worker'
import { requireCapability, type BrokerConnection } from '../broker/provider'
import { getQueue } from '../client'
import { browseStream } from '../amqp/client'
import { fitMessages } from '../message-tools'
import type { StreamMessage, StreamOffset } from '../protocol-stream'
import '../protocol-stream'

const invalid = (message: string) => Object.assign(new Error(message), { code: 'invalid_params' })
const nonnegative = (n: unknown): n is number => typeof n === 'number' && Number.isSafeInteger(n) && n >= 0
function validOffset(offset: unknown): offset is StreamOffset {
  return offset === 'first' || offset === 'last' || offset === 'next' || nonnegative(offset) ||
    (!!offset && typeof offset === 'object' && 'timestamp' in offset && nonnegative(offset.timestamp))
}

export function registerStream(orca: OrcaWorkerApi, deps: { connection: () => Promise<BrokerConnection> }): void {
  orca.panels.handle('rmq.streamBrowse', async input => {
    if (typeof input?.vhost !== 'string' || typeof input.queue !== 'string' || !input.queue.trim()) throw invalid('vhost and queue are required.')
    if (!validOffset(input.offset)) throw invalid('offset must be first, last, next, a nonnegative integer or an AMQP timestamp.')
    const count = input.count ?? 50
    if (!Number.isInteger(count) || count < 1 || count > 200) throw invalid('count must be a whole number 1–200.')
    const { config, password, provider } = await deps.connection()
    if (provider) requireCapability(provider, 'stream', 'Streams')
    const queue = await getQueue(config, password, input.vhost, input.queue).catch(() => {
      throw new Error('Could not look up queue type through the Management API.')
    })
    if (queue?.type !== 'stream') throw invalid('Stream browsing is only supported for stream queues.')
    const result = await browseStream({ ...input, count, config, password })
    return { ...result, messages: fitMessages(result.messages) as StreamMessage[] }
  })
}
