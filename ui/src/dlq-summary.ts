// Pure summary of the most recent x-death entry of each peeked message.
import type { PeekMessage } from './actions'

export type DeathReason = 'rejected' | 'expired' | 'maxlen' | 'delivery_limit' | 'other'
export type DeathReasonCount = { reason: DeathReason; count: number }
export type DeathSource = { queue: string; exchange: string; routingKeys: string[]; count: number }
export type DeathSummary = {
  reasons: DeathReasonCount[]
  sources: DeathSource[]
  oldest: number | null
  newest: number | null
  /** Sum of the counts in valid most-recent death entries, not the number of peeked messages. */
  total: number
  latest?: {id:string;reason:DeathReason;preview:string;time:number|null}[]
  sampled?: number
  sourceMatches?: Record<string,number>
}

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}

function timeMs(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value) && value >= 0)
    return value < 1e12 ? value * 1000 : value
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T/.test(value)) {
    const ms = Date.parse(value)
    return Number.isFinite(ms) ? ms : null
  }
  return null
}

function reasonOf(reason: string): DeathReason {
  switch (reason) {
    case 'rejected': case 'expired': case 'maxlen': case 'delivery_limit': return reason
    default: return 'other'
  }
}

export function summarizeDeaths(messages: readonly PeekMessage[]): DeathSummary {
  const reasons = new Map<DeathReason, number>()
  const sources = new Map<string, DeathSource>()
  let oldest: number | null = null, newest: number | null = null, total = 0
  for (const message of messages) {
    const properties = object(message.properties)
    const deaths = object(properties.headers)['x-death']
    const death = object(Array.isArray(deaths) ? deaths[0] : null)
    const { count, queue, exchange, reason } = death
    if (typeof count !== 'number' || !Number.isSafeInteger(count) || count <= 0 ||
      typeof queue !== 'string' || !queue || typeof reason !== 'string' || !reason) continue
    const type = reasonOf(reason)
    reasons.set(type, (reasons.get(type) ?? 0) + count)
    total += count
    const sourceExchange = typeof exchange === 'string' ? exchange : ''
    const routing = death['routing-keys']
    const routingKeys = Array.isArray(routing) ? routing.filter((key): key is string => typeof key === 'string') : []
    const key = JSON.stringify([queue, sourceExchange])
    const previous = sources.get(key)
    sources.set(key, { queue, exchange: sourceExchange,
      routingKeys: [...new Set([...(previous?.routingKeys ?? []), ...routingKeys])].sort(),
      count: (previous?.count ?? 0) + count })
    const ms = timeMs(death.time) ?? timeMs(properties.timestamp)
    if (ms !== null) {
      oldest = oldest === null ? ms : Math.min(oldest, ms)
      newest = newest === null ? ms : Math.max(newest, ms)
    }
  }
  return {
    reasons: [...reasons].map(([reason, count]) => ({ reason, count })).sort((a, b) => b.count - a.count || a.reason.localeCompare(b.reason)),
    sources: [...sources.values()].sort((a, b) => b.count - a.count || a.queue.localeCompare(b.queue) || a.exchange.localeCompare(b.exchange)),
    oldest, newest, total
  }
}

/** A bounded preview from the same requeued sample; no independent fetch. */
export function deathPreviews(messages:readonly PeekMessage[]) {
  const sourceMatches:Record<string,number> = Object.create(null)
  const latest = messages.flatMap((message,i)=>{
    const p=object(message.properties), deaths=object(p.headers)['x-death']
    const death=object(Array.isArray(deaths)?deaths[0]:null)
    if(typeof death.queue==='string') sourceMatches[death.queue]=(sourceMatches[death.queue]??0)+1
    if(typeof death.reason!=='string') return []
    return [{id:typeof p.message_id==='string'?p.message_id:'#'+(i+1),reason:reasonOf(death.reason),preview:message.payload.replace(/\s+/g,' ').slice(0,180),time:timeMs(death.time)??timeMs(p.timestamp)}]
  }).sort((a,b)=>(b.time??0)-(a.time??0)).slice(0,3)
  return {latest,sampled:messages.length,sourceMatches}
}
