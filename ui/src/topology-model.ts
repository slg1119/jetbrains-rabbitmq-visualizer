// Pure topology graph building for the Topology tab: the routing tree (exchange → routing key →
// destinations) and dead-letter chains (queue → DLX → DLQ → …). No imports: the worker normalizes
// with it, the panel builds trees from it and tests run it directly.

export type TopoExchange = { name: string; vhost: string; type: string; internal: boolean }
export type TopoBinding = {
  vhost: string
  source: string
  destination: string
  destinationType: 'queue' | 'exchange'
  routingKey: string
}
export type TopoQueue = {
  name: string
  vhost: string
  messages: number
  consumers: number
  /** `x-dead-letter-exchange`; '' is the default exchange, null when the queue does not dead-letter. */
  dlx: string | null
  /** `x-dead-letter-routing-key`; null means each message keeps its original routing key. */
  dlxRoutingKey: string | null
}
export type Topology = {
  /** The vhost read, or null for all vhosts. */
  vhost: string | null
  exchanges: TopoExchange[]
  bindings: TopoBinding[]
  queues: TopoQueue[]
  fetchedAt: number
}

/** A tree item as Orca's `Tree` takes it (kept structural so this file has no imports). */
export type TopoIcon = 'branch' | 'database' | 'link' | 'warning' | 'refresh' | 'info'
export type TopoItem = { key: string; label: string; description?: string; icon?: TopoIcon; children?: TopoItem[] }
export type Target = { kind: 'queue' | 'exchange'; vhost: string; name: string }
export type TopoTree = {
  items: TopoItem[]
  /** What `onAction` opens, by item key. Routing keys and notes have none. */
  targets: Record<string, Target>
  /** Keys of the items that have children (to expand everything a filter left). */
  parents: string[]
  /** Items drawn; past MAX_TREE_ITEMS the rest is cut and `truncated` is true. */
  count: number
  truncated: boolean
}
export type DeadLetterTree = TopoTree & {
  /** Queues with a dead-letter exchange (before the filter). */
  chains: number
  /** Resolved DLQs that hold messages, most first (before the filter). */
  loaded: { vhost: string; name: string; messages: number }[]
}

/** Orca draws at most 2000 Tree items; stay well below. */
export const MAX_TREE_ITEMS = 1500
/** Dead-letter hops followed from one queue before giving up. */
export const MAX_DLX_DEPTH = 8
export const DEFAULT_EXCHANGE_LABEL = '(AMQP default)'

// ---------------------------------------------------------------------------
// Normalization (worker side)

type Raw = Record<string, unknown>
const obj = (v: unknown): Raw => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Raw) : {})
const str = (v: unknown) => (typeof v === 'string' ? v : '')
const num = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) ? v : 0)
const arr = (v: unknown): unknown[] => (Array.isArray(v) ? v : [])

export function normalizeTopology(
  raw: { exchanges: unknown; bindings: unknown; queues: unknown },
  vhost: string | null,
  now: number
): Topology {
  const exchanges = arr(raw.exchanges).map(obj).map(e => ({
    name: str(e.name), vhost: str(e.vhost), type: str(e.type) || 'direct', internal: e.internal === true
  }))
  const bindings = arr(raw.bindings).map(obj).map(b => ({
    vhost: str(b.vhost), source: str(b.source), destination: str(b.destination),
    destinationType: b.destination_type === 'exchange' ? 'exchange' as const : 'queue' as const,
    routingKey: str(b.routing_key)
  })).filter(b => b.destination)
  const queues = arr(raw.queues).map(obj).map(q => {
    const args = obj(q.arguments)
    const dlx = args['x-dead-letter-exchange']
    const rk = args['x-dead-letter-routing-key']
    return {
      name: str(q.name), vhost: str(q.vhost), messages: num(q.messages), consumers: num(q.consumers),
      dlx: typeof dlx === 'string' ? dlx : null,
      dlxRoutingKey: typeof rk === 'string' ? rk : null
    }
  }).filter(q => q.name)
  return { vhost, exchanges, bindings, queues, fetchedAt: now }
}

// ---------------------------------------------------------------------------
// Routing

/** AMQP topic matching: words split on '.', `*` is exactly one word, `#` is zero or more. */
export function topicMatches(pattern: string, key: string): boolean {
  const p = pattern.split('.'), k = key.split('.')
  const memo = new Map<string, boolean>()
  const at = (i: number, j: number): boolean => {
    const id = i + ':' + j
    const known = memo.get(id)
    if (known !== undefined) return known
    let out: boolean
    if (i === p.length) out = j === k.length
    else if (p[i] === '#') out = at(i + 1, j) || (j < k.length && at(i, j + 1))
    else out = j < k.length && (p[i] === '*' || p[i] === k[j]) && at(i + 1, j + 1)
    memo.set(id, out)
    return out
  }
  return at(0, 0)
}

export type Delivery = {
  /** Queue name the message lands in. */
  name: string
  queue: TopoQueue | undefined
  /** True when routing depends on something we cannot see (headers, original key, plugin types). */
  possible: boolean
}
export type RouteResult = { deliveries: Delivery[]; missingExchange: boolean; unknownKey: boolean }

const id = (vhost: string, name: string) => JSON.stringify([vhost, name])

/** Index of a topology for repeated lookups. */
export type TopoIndex = {
  queue: (vhost: string, name: string) => TopoQueue | undefined
  exchange: (vhost: string, name: string) => TopoExchange | undefined
  from: (vhost: string, source: string) => TopoBinding[]
}

export function indexTopology(t: Topology): TopoIndex {
  const queues = new Map(t.queues.map(q => [id(q.vhost, q.name), q]))
  const exchanges = new Map(t.exchanges.map(e => [id(e.vhost, e.name), e]))
  const bySource = new Map<string, TopoBinding[]>()
  for (const b of t.bindings) {
    const k = id(b.vhost, b.source)
    const list = bySource.get(k)
    if (list) list.push(b)
    else bySource.set(k, [b])
  }
  return {
    queue: (vhost, name) => queues.get(id(vhost, name)),
    exchange: (vhost, name) => exchanges.get(id(vhost, name)),
    from: (vhost, source) => bySource.get(id(vhost, source)) ?? []
  }
}

/**
 * Where a message published to `exchange` with `routingKey` (null: unknown, the message's original
 * key) ends up. Follows exchange-to-exchange bindings; a loop of exchanges is cut.
 */
export function route(ix: TopoIndex, vhost: string, exchange: string, routingKey: string | null): RouteResult {
  const out: RouteResult = { deliveries: [], missingExchange: false, unknownKey: false }
  const seen = new Set<string>()
  const add = (name: string, possible: boolean) => {
    const known = out.deliveries.find(d => d.name === name)
    if (known) known.possible = known.possible && possible
    else out.deliveries.push({ name, queue: ix.queue(vhost, name), possible })
  }
  const walk = (ex: string, possible: boolean, top: boolean) => {
    if (seen.has(ex)) return
    seen.add(ex)
    if (ex === '') {
      if (routingKey === null) out.unknownKey = true
      else add(routingKey, possible)
      return
    }
    const e = ix.exchange(vhost, ex)
    if (!e) {
      if (top) out.missingExchange = true
      return
    }
    for (const b of ix.from(vhost, ex)) {
      let match: boolean, maybe = possible
      if (e.type === 'fanout') match = true
      else if (routingKey === null) { match = true; maybe = true; out.unknownKey = true }
      else if (e.type === 'direct') match = b.routingKey === routingKey
      else if (e.type === 'topic') match = topicMatches(b.routingKey, routingKey)
      else { match = true; maybe = true } // headers, x-consistent-hash, plugins: not decidable here
      if (!match) continue
      if (b.destinationType === 'exchange') walk(b.destination, maybe, false)
      else add(b.destination, maybe)
    }
  }
  walk(exchange, false, true)
  return out
}

// ---------------------------------------------------------------------------
// Tree building

const plural = (n: number, one: string, many = one + 's') => `${n} ${n === 1 ? one : many}`
const queueStats = (q: TopoQueue) => `${plural(q.messages, 'msg')} · ${plural(q.consumers, 'consumer')}`
export const exchangeLabel = (name: string) => name || DEFAULT_EXCHANGE_LABEL
const byName = <T extends { name: string; vhost: string }>(a: T, b: T) =>
  a.vhost.localeCompare(b.vhost) || (a.name === '' ? -1 : b.name === '' ? 1 : a.name.localeCompare(b.name))

class Builder {
  targets: Record<string, Target> = {}
  parents: string[] = []
  count = 0
  truncated = false
  /** Reserves room for one item; false once the cap is reached. */
  room(): boolean {
    if (this.count >= MAX_TREE_ITEMS) { this.truncated = true; return false }
    this.count++
    return true
  }
  item(key: string, label: string, extra: Omit<TopoItem, 'key' | 'label'> = {}, target?: Target): TopoItem {
    if (target) this.targets[key] = target
    const out: TopoItem = { key, label, ...extra }
    if (out.children && out.children.length) this.parents.push(key)
    else delete out.children
    return out
  }
}

/** Routing tree: exchange → routing key → destination queues and exchanges. */
export function routingTree(t: Topology, opts: { filter?: string; showDefault?: boolean } = {}): TopoTree {
  const term = (opts.filter ?? '').trim().toLowerCase()
  const has = (s: string) => !term || s.toLowerCase().includes(term)
  const ix = indexTopology(t)
  const multi = new Set(t.exchanges.map(e => e.vhost)).size > 1
  const b = new Builder()
  const items: TopoItem[] = []
  for (const e of [...t.exchanges].sort(byName)) {
    const label = exchangeLabel(e.name)
    const xKey = JSON.stringify(['x', e.vhost, e.name])
    const target: Target = { kind: 'exchange', vhost: e.vhost, name: e.name }
    const all = ix.from(e.vhost, e.name)
    const head = [multi ? e.vhost : '', e.type, e.internal ? 'internal' : ''].filter(Boolean)
    if (e.name === '' && !opts.showDefault) {
      if (!has(label) || !b.room()) continue
      items.push(b.item(xKey, label, { icon: 'branch', description: [...head, `${plural(all.length, 'implicit binding')} hidden`].join(' · ') }, target))
      continue
    }
    const nameHit = has(label)
    const shown = nameHit ? all : all.filter(x => has(x.routingKey) || has(x.destination))
    if (!nameHit && !shown.length) continue
    if (!b.room()) break
    const groups = new Map<string, TopoBinding[]>()
    for (const x of shown) {
      const list = groups.get(x.routingKey)
      if (list) list.push(x)
      else groups.set(x.routingKey, [x])
    }
    const keys: TopoItem[] = []
    for (const [rk, list] of [...groups].sort((p, q) => p[0].localeCompare(q[0]))) {
      if (!b.room()) break
      const rKey = JSON.stringify(['r', e.vhost, e.name, rk])
      const dests: TopoItem[] = []
      let messages = 0
      list.sort((p, q) => p.destinationType.localeCompare(q.destinationType) || p.destination.localeCompare(q.destination))
      list.forEach((x, i) => {
        if (!b.room()) return
        const dKey = JSON.stringify(['d', e.vhost, e.name, rk, x.destinationType, x.destination, i])
        if (x.destinationType === 'exchange') {
          const dx = ix.exchange(e.vhost, x.destination)
          dests.push(b.item(dKey, x.destination, { icon: 'branch', description: `exchange${dx ? ' · ' + dx.type : ''}` }, { kind: 'exchange', vhost: e.vhost, name: x.destination }))
          return
        }
        const q = ix.queue(e.vhost, x.destination)
        if (q) messages += q.messages
        dests.push(b.item(dKey, x.destination, { icon: 'database', description: q ? queueStats(q) : 'queue not found' }, { kind: 'queue', vhost: e.vhost, name: x.destination }))
      })
      const rkLabel = rk === '' ? (e.type === 'fanout' || e.type === 'headers' ? '(any routing key)' : '(empty routing key)') : rk
      keys.push(b.item(rKey, rkLabel, {
        icon: 'link',
        description: `${plural(list.length, 'destination')}${messages ? ' · ' + plural(messages, 'msg') : ''}`,
        children: dests
      }))
    }
    const description = [...head, plural(all.length, 'binding'), shown.length < all.length ? `${shown.length} shown` : ''].filter(Boolean).join(' · ')
    items.push(b.item(xKey, label, { icon: 'branch', description, children: keys }, target))
  }
  return { items, targets: b.targets, parents: b.parents, count: b.count, truncated: b.truncated }
}

/**
 * Dead-letter chains: queue → its DLX and routing key → the queues that receive its dead letters,
 * and onward while those dead-letter too. A queue already on the path ends the chain as a cycle.
 */
export function deadLetterTree(t: Topology, opts: { filter?: string } = {}): DeadLetterTree {
  const term = (opts.filter ?? '').trim().toLowerCase()
  const ix = indexTopology(t)
  const multi = new Set(t.queues.map(q => q.vhost)).size > 1
  const sources = t.queues.filter(q => q.dlx !== null).sort(byName)
  const b = new Builder()
  const loaded = new Map<string, { vhost: string; name: string; messages: number }>()

  // Every name a chain touches, for the filter and the "DLQs with messages" list (no cap here).
  const touched = (q: TopoQueue): string[] => {
    const names: string[] = [q.name]
    const walk = (cur: TopoQueue, path: Set<string>, depth: number) => {
      if (cur.dlx === null || depth >= MAX_DLX_DEPTH) return
      names.push(exchangeLabel(cur.dlx))
      for (const d of route(ix, cur.vhost, cur.dlx, cur.dlxRoutingKey).deliveries) {
        names.push(d.name)
        if (d.queue && d.queue.messages > 0) loaded.set(id(d.queue.vhost, d.queue.name), { vhost: d.queue.vhost, name: d.queue.name, messages: d.queue.messages })
        if (d.queue && !path.has(d.name)) walk(d.queue, new Set([...path, d.name]), depth + 1)
      }
    }
    walk(q, new Set([q.name]), 0)
    return names
  }

  const hop = (cur: TopoQueue, path: string[], prefix: unknown[], depth: number): TopoItem | null => {
    if (cur.dlx === null || !b.room()) return null
    const key = JSON.stringify([...prefix, 'dlx'])
    const r = route(ix, cur.vhost, cur.dlx, cur.dlxRoutingKey)
    const children: TopoItem[] = []
    if (r.missingExchange) {
      if (b.room()) children.push(b.item(key + '!missing', `Exchange "${cur.dlx}" does not exist`, { icon: 'warning', description: 'dead letters are dropped' }))
    } else if (!r.deliveries.length) {
      if (b.room()) children.push(r.unknownKey && cur.dlx === ''
        ? b.item(key + '!key', "Uses each message's original routing key", { icon: 'info', description: 'target depends on the message' })
        : b.item(key + '!none', 'No queue is bound for this routing key', { icon: 'warning', description: 'dead letters are dropped' }))
    }
    r.deliveries.forEach((d, i) => {
      if (!b.room()) return
      const dKey = JSON.stringify([...prefix, 'q', d.name, i])
      if (!d.queue) {
        children.push(b.item(dKey, d.name, { icon: 'warning', description: 'queue not found · dead letters are dropped' }))
        return
      }
      const q = d.queue
      const maybe = d.possible ? ' · if the key matches' : ''
      if (path.includes(q.name)) {
        children.push(b.item(dKey, q.name, { icon: 'refresh', description: `cycle: back to an earlier queue · ${plural(q.messages, 'msg')}${maybe}` }, { kind: 'queue', vhost: q.vhost, name: q.name }))
        return
      }
      const warn = q.messages > 0
      const next = depth + 1 < MAX_DLX_DEPTH ? hop(q, [...path, q.name], [...prefix, 'q', d.name, i], depth + 1) : null
      const description = `${warn ? '⚠ ' : ''}DLQ · ${plural(q.messages, 'msg')}${warn ? ' waiting' : ''}${maybe}` +
        (q.dlx !== null && depth + 1 >= MAX_DLX_DEPTH ? ' · chain continues' : '')
      children.push(b.item(dKey, q.name, { icon: warn ? 'warning' : 'database', description, children: next ? [next] : undefined }, { kind: 'queue', vhost: q.vhost, name: q.name }))
    })
    const rkText = cur.dlxRoutingKey === null ? 'original routing key' : cur.dlxRoutingKey === '' ? 'empty routing key' : `key ${cur.dlxRoutingKey}`
    return b.item(key, `→ ${exchangeLabel(cur.dlx)}`, { icon: 'branch', description: rkText, children }, { kind: 'exchange', vhost: cur.vhost, name: cur.dlx })
  }

  const items: TopoItem[] = []
  for (const q of sources) {
    const names = touched(q)
    if (term && !names.some(n => n.toLowerCase().includes(term))) continue
    if (!b.room()) continue
    const prefix = ['c', q.vhost, q.name]
    const next = hop(q, [q.name], prefix, 0)
    items.push(b.item(JSON.stringify(prefix), q.name, {
      icon: 'database',
      description: [multi ? q.vhost : '', queueStats(q)].filter(Boolean).join(' · '),
      children: next ? [next] : undefined
    }, { kind: 'queue', vhost: q.vhost, name: q.name }))
  }
  return {
    items, targets: b.targets, parents: b.parents, count: b.count, truncated: b.truncated,
    chains: sources.length,
    loaded: [...loaded.values()].sort((x, y) => y.messages - x.messages || x.name.localeCompare(y.name))
  }
}
