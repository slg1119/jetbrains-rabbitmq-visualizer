// Worker handlers for redrive and message search; src/worker.ts registers them with one line.
import type { OrcaWorkerApi } from 'orca/worker'
import type { Config } from '../model'
import type { BrokerConnection, BrokerProvider } from '../broker/provider'
import type { SqsProvider } from '../sqs/provider'
import type { PeekMessage, PeekResult } from '../actions'
import '../protocol-messages'
import { getMessages, type PeekedMessage } from '../client'
import { parseRedriveCount, fitMessages, MAX_SEARCH_FETCH, SEARCH_PAYLOAD_BUDGET, type RedriveCount } from '../message-tools'
import { redrive, redriveTargets, type RedriveTiming } from './redrive'
import { registerTopology } from './topology'
import { registerCluster } from './cluster'
import { registerLinks } from './links'
import { registerMove } from './move'
import { registerReplay } from './replay'
import { registerAdmin } from './admin'
import { registerFlow } from './flow'
import { registerTap } from './tap'
import { registerStream } from './stream'

type HandlerConnection = BrokerConnection & { provider: BrokerProvider }

export type HandlerDeps = {
  /** Current settings and password. */
  connection: () => Promise<HandlerConnection>
  /** Runs a management action: refused when readOnly, API errors mapped to host codes, then a poll. */
  mutate: <T>(action: string, run: (config: Config, password: string, provider: BrokerProvider) => Promise<T>, connection?: HandlerConnection) => Promise<T>
  /** Tests shorten the shovel poll. */
  timing?: RedriveTiming
}

const invalid = (message: string) => Object.assign(new Error(message), { code: 'invalid_params' as const })

function text(value: unknown, field: string, allowEmpty = false): string {
  if (typeof value !== 'string' || (!allowEmpty && !value.trim())) throw invalid(`${field} must be a${allowEmpty ? '' : ' non-empty'} string.`)
  return value
}

export function registerMessageTools(orca: OrcaWorkerApi, deps: HandlerDeps): void {
  orca.panels.handle('rmq.redriveTargets', async input => {
    const vhost = text(input?.vhost, 'vhost', true), queue = text(input?.queue, 'queue')
    const { config, password, provider } = await deps.connection()
    if (provider.kind === 'sqs') return (provider as SqsProvider).redriveTargets(queue)
    return redriveTargets(config, password, vhost, queue)
  })

  orca.panels.handle('rmq.redrive', async (input, context) => {
    const vhost = text(input?.vhost, 'vhost', true), from = text(input?.from, 'from')
    const connection = await deps.connection()
    const { provider } = connection
    if (provider.kind === 'sqs') {
      // The shared RabbitMQ request type predates the optional SQS rate and destination.
      const to = text(input.to ?? '', 'to', true) || undefined
      if (from === to) throw invalid('Source and target are the same queue.')
      const maxPerSecond = 'maxPerSecond' in input ? input.maxPerSecond : undefined
      if (maxPerSecond !== undefined && (typeof maxPerSecond !== 'number' || !Number.isInteger(maxPerSecond) || maxPerSecond < 1 || maxPerSecond > 500))
        throw invalid('maxPerSecond must be a whole number 1–500.')
      return deps.mutate(to ? `Redrive from "${from}" to "${to}"` : `Redrive from "${from}"`,
        () => (provider as SqsProvider).redrive({ from, to, maxPerSecond }), connection)
    }
    const to = text(input.to, 'to')
    const count: RedriveCount | null = input.count === 'all' ? 'all'
      : typeof input.count === 'number' ? parseRedriveCount(String(input.count)) : null
    if (count === null) throw invalid('count must be "all" or a whole number 1–10000.')
    if (from === to) throw invalid('Source and target are the same queue.')
    return deps.mutate(`Redrive from "${from}" to "${to}"`, (config, password) =>
      redrive(config, password, { vhost, from, to, count, stripXDeath: input.stripXDeath !== false, signal: context?.signal }, deps.timing), connection)
  })

  orca.panels.handle('rmq.searchFetch', input => {
    const vhost = text(input?.vhost, 'vhost', true), queue = text(input?.queue, 'queue')
    const count = typeof input?.count === 'number' && Number.isFinite(input.count) ? Math.max(1, Math.min(MAX_SEARCH_FETCH, Math.floor(input.count))) : 1
    // Requeue only: these messages go back to the queue (marked redelivered).
    return deps.mutate('Fetch for search', async (config, password, provider) => {
      if (provider.kind === 'sqs') return peekAnswer(await provider.getMessages(vhost, queue, count, true), true)
      const truncate = Math.max(512, Math.floor(SEARCH_PAYLOAD_BUDGET / count))
      const raw = await getMessages(config, password, vhost, queue, count, true, { max: MAX_SEARCH_FETCH, truncate })
      return peekAnswer(raw, true)
    })
  })
  registerTopology(orca, deps); registerAdmin(orca, deps); registerTap(orca, deps)
  registerFlow(orca, deps); registerCluster(orca, deps)
  registerLinks(orca, deps)
  registerMove(orca, deps); registerReplay(orca, deps); registerStream(orca, deps)
}

/**
 * The answer to rmq.peek and rmq.searchFetch: messages with payloads trimmed to keep the whole answer
 * under Orca's 1 MiB cap (see fitMessages). The server counts down as it hands messages out;
 * requeued ones go back, so they count again.
 */
export function peekAnswer(raw: PeekedMessage[], requeue: boolean): PeekResult {
  const messages = fitMessages(raw.map(toPeek))
  const last = messages.at(-1)
  return { messages, remaining: last ? last.remaining + (requeue ? messages.length : 0) : 0 }
}

export function toPeek(m: PeekedMessage): PeekMessage {
  return {
    payload: typeof m.payload === 'string' ? m.payload : '',
    encoding: m.payload_encoding === 'base64' ? 'base64' : 'string',
    bytes: typeof m.payload_bytes === 'number' ? m.payload_bytes : 0,
    redelivered: m.redelivered === true,
    exchange: typeof m.exchange === 'string' ? m.exchange : '',
    routingKey: typeof m.routing_key === 'string' ? m.routing_key : '',
    properties: m.properties && typeof m.properties === 'object' && !Array.isArray(m.properties) ? m.properties : {},
    remaining: typeof m.message_count === 'number' ? m.message_count : 0
  }
}
