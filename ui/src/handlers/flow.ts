// `rmq.flow`: one tick of the live flow graph (src/flow/). Read only: GET requests only.
// Per tick: six column-filtered lists (queues, exchanges, bindings, channels, connections,
// consumers), the overview's rates_mode at most every 30 s, and the details of at most 30 busy
// exchanges (skipped where RabbitMQ leaves them empty). Ticks never overlap: an identical ask joins
// the one in flight, any other waits for it.
import type { OrcaWorkerApi } from 'orca/worker'
import '../protocol-flow'
import { getExchange, getRatesMode, listBindings, listFlowChannels, listFlowConnections, listFlowConsumers, listFlowExchanges, listFlowQueues, ApiError } from '../client'
import { buildFlow, busyExchanges, clampMaxNodes, normalizeFlowInput, parseRatesMode, type FlowGraph, type FlowRequest, type RatesMode } from '../flow-model'
import { requireCapability, type BrokerConnection } from '../broker/provider'

const RATES_MODE_TTL_MS = 30_000
const DETAIL_CONCURRENCY = 6

type Failure = Error & { code: 'invalid_params' | 'not_permitted' | 'action_failed' }
const failure = (code: Failure['code'], message: string): Failure => Object.assign(new Error(message), { code })

export function registerFlow(orca: OrcaWorkerApi, deps: { connection: () => Promise<BrokerConnection> }): void {
  const flow = createFlowService(deps)
  orca.panels.handle('rmq.flow', input => flow.tick(input))
}

export type FlowService = { tick(input: FlowRequest | undefined): Promise<FlowGraph> }

export function createFlowService(deps: { connection: () => Promise<BrokerConnection> }, clock: () => number = Date.now): FlowService {
  let tail: Promise<unknown> = Promise.resolve()
  let inFlight: { key: string; promise: Promise<FlowGraph> } | null = null
  /** Node ids kept last tick, per broker + vhost + budget (hysteresis for truncation). */
  const previous = new Map<string, string[]>()
  let rates: { url: string; mode: RatesMode; at: number } | null = null
  /** Brokers (url) whose exchange details came back empty while busy: basic rates mode. */
  const emptyDetails = new Set<string>()

  async function ratesModeOf(config: Parameters<typeof getRatesMode>[0], password: string, counter: { n: number }): Promise<RatesMode> {
    const now = clock()
    if (rates && rates.url === config.url && now - rates.at < RATES_MODE_TTL_MS) return rates.mode
    counter.n++
    const overview = await getRatesMode(config, password).catch(() => null)
    const mode = parseRatesMode(overview?.rates_mode)
    if (rates?.url !== config.url || rates.mode !== mode) emptyDetails.delete(config.url)
    rates = { url: config.url, mode, at: now }
    return mode
  }

  async function run(input: FlowRequest & { maxNodes: number }): Promise<FlowGraph> {
    const { config, password, provider } = await deps.connection()
    if (provider) requireCapability(provider, 'flow', 'Flow')
    const vhost = input.vhost || config.vhost || undefined
    const counter = { n: 6 }
    let lists: unknown[]
    let ratesMode: RatesMode
    try {
      ;[ratesMode, ...lists] = await Promise.all([
        ratesModeOf(config, password, counter),
        listFlowQueues(config, password, vhost),
        listFlowExchanges(config, password, vhost),
        listBindings(config, password, vhost),
        listFlowChannels(config, password, vhost),
        listFlowConnections(config, password, vhost),
        listFlowConsumers(config, password, vhost)
      ])
    } catch (error) { throw mapFlowError(error) }
    const [queues, exchanges, bindings, channels, connections, consumers] = lists
    const base = normalizeFlowInput({ queues, exchanges, bindings, channels, connections, consumers, ratesMode })

    // Exact edges: details of the busiest exchanges, unless this broker leaves them empty.
    let details = base.details
    let skipped = 0
    if (ratesMode !== 'none' && !emptyDetails.has(config.url)) {
      const { pick, skipped: rest } = busyExchanges(base.exchanges)
      skipped = rest
      counter.n += pick.length
      const raw = (await mapLimit(pick, DETAIL_CONCURRENCY, e => getExchange(config, password, e.vhost, e.name).catch(() => null))).filter(Boolean)
      details = normalizeFlowInput({ details: raw }).details
      if (pick.length && ratesMode !== 'detailed' && details.every(d => !d.incoming.length && !d.outgoing.length)) {
        emptyDetails.add(config.url)
        skipped = 0
      }
    }
    const key = JSON.stringify([config.url, vhost, input.maxNodes, input.groupBy, input.expand])
    const graph = buildFlow({ ...base, details }, {
      vhost: vhost ?? null,
      maxNodes: input.maxNodes,
      groupBy: input.groupBy,
      expand: input.expand,
      metric: config.metric,
      warnAt: config.warnAt,
      dangerAt: config.dangerAt,
      dlqPattern: config.dlqPattern,
      previous: previous.get(key),
      detailsSkipped: skipped,
      now: clock(),
      requests: counter.n
    })
    previous.set(key, graph.nodes.filter(n => !n.more).map(n => n.id))
    if (previous.size > 16) previous.delete(previous.keys().next().value as string)
    return graph
  }

  return {
    tick(input) {
      const vhost = input?.vhost
      if (vhost !== undefined && typeof vhost !== 'string') return Promise.reject(failure('invalid_params', 'vhost must be a string.'))
      const maxNodes = input?.maxNodes
      if (maxNodes !== undefined && (typeof maxNodes !== 'number' || !Number.isFinite(maxNodes))) return Promise.reject(failure('invalid_params', 'maxNodes must be a number.'))
      const groupBy = input?.groupBy ?? 'prefix'
      if (groupBy !== 'prefix' && groupBy !== 'none') return Promise.reject(failure('invalid_params', 'groupBy must be prefix or none.'))
      const expand = input?.expand ?? []
      if (!Array.isArray(expand) || expand.some(id => typeof id !== 'string')) return Promise.reject(failure('invalid_params', 'expand must be an array of strings.'))
      const ask: FlowRequest & { maxNodes: number } = { vhost: vhost || undefined, maxNodes: clampMaxNodes(maxNodes), groupBy, expand: [...new Set(expand)].sort() }
      const key = JSON.stringify(ask)
      if (inFlight?.key === key) return inFlight.promise
      const promise = tail.then(() => run(ask), () => run(ask))
      const entry = { key, promise }
      inFlight = entry
      // Cleared before the caller's own continuation runs, so the next ask starts a fresh tick.
      const clear = () => { if (inFlight === entry) inFlight = null }
      promise.then(clear, clear)
      tail = promise.catch(() => {})
      return promise
    }
  }
}

/** Runs `fn` over `items` with at most `limit` at once, keeping order. */
async function mapLimit<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = new Array(items.length)
  let next = 0
  const worker = async () => { while (next < items.length) { const i = next++; out[i] = await fn(items[i]) } }
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker))
  return out
}

function mapFlowError(error: unknown): Failure {
  if (error instanceof ApiError) {
    const s = error.status
    const code = s === 401 || s === 403 ? 'not_permitted' : s === 400 || s === 404 ? 'invalid_params' : 'action_failed'
    const hint = s === 404 ? 'not found (is the vhost right?)' : s === 403 ? 'permission denied for this user' : s === 401 ? 'authentication failed' : s === null ? 'RabbitMQ is unreachable' : 'RabbitMQ returned an error'
    return failure(code, `Live flow failed: ${hint}. ${error.message}`)
  }
  return failure('action_failed', `Live flow failed: ${error instanceof Error ? error.message : String(error)}`)
}
