// Client for the RabbitMQ Management HTTP API (worker only: uses fetch).
import type { DeclareExchangeRequest, DeleteExchangeRequest, BindingTarget, BindRequest, UnbindRequest } from './actions'
import type { Config, RawNode, RawOverview, RawQueue } from './model'
import type { ClusterNodeInput, ClusterQueueInput } from './cluster-model'

const TIMEOUT_MS = 4000

const QUEUE_COLUMNS =
  'name,vhost,type,durable,auto_delete,messages,messages_ready,messages_unacknowledged,consumers,state,arguments,message_stats'
const NODE_COLUMNS =
  'name,running,mem_used,mem_limit,mem_alarm,disk_free,disk_free_limit,disk_free_alarm'
const OVERVIEW_COLUMNS = 'cluster_name,rabbitmq_version,object_totals'

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number | null
  ) {
    super(message)
  }
}

type Method = 'GET' | 'POST' | 'PUT' | 'DELETE'

/** One call to the Management API. `path` starts with `/api/`. Answers parsed JSON, or null for an empty body. */
export async function api<T = unknown>(
  config: Config,
  password: string,
  method: Method,
  path: string,
  body?: unknown
): Promise<T> {
  const base = config.url.trim().replace(/\/+$/, '')
  if (!/^https?:\/\//i.test(base)) {
    throw new ApiError(`Invalid URL "${config.url}" (needs http:// or https://)`, null)
  }
  if (!path.startsWith('/api/')) throw new ApiError(`Bad API path ${path}`, null)
  const auth = `Basic ${base64(`${config.username}:${password}`)}`
  let res: Response
  try {
    res = await fetch(`${base}${path}`, {
      method,
      headers: {
        authorization: auth,
        // Prefer JSON but accept anything: the purge endpoint answers 406 to a JSON-only Accept.
        accept: 'application/json, */*;q=0.5',
        ...(body === undefined ? {} : { 'content-type': 'application/json' })
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(TIMEOUT_MS)
    })
  } catch (error) {
    throw new ApiError(`Cannot reach ${hostLabel(base)}: ${reason(error)}`, null)
  }
  const route = `${method} ${path.split('?')[0]}`
  if (res.status === 401) {
    throw new ApiError(`Authentication failed (401) for user "${config.username}"`, 401)
  }
  const text = await res.text().catch(() => '')
  if (!res.ok) {
    let detail = text
    try {
      const parsed = JSON.parse(text) as { reason?: string; error?: string }
      detail = parsed.reason ?? parsed.error ?? text
    } catch {
      // keep raw text
    }
    throw new ApiError(
      `${route} → ${res.status} ${res.statusText}${detail ? `: ${String(detail).slice(0, 300)}` : ''}`,
      res.status
    )
  }
  if (!text) return null as T
  try {
    return JSON.parse(text) as T
  } catch {
    throw new ApiError(`${route} did not return JSON`, res.status)
  }
}

const v = (vhost: string) => encodeURIComponent(vhost || '/')
const n = (name: string) => encodeURIComponent(name)

// ---------------------------------------------------------------------------
// Reads

export type RawData = { overview: RawOverview; queues: RawQueue[]; nodes: RawNode[] }

/** Everything the status bar and overview need, in one round. */
export async function fetchRaw(config: Config, password: string): Promise<RawData> {
  const queuesPath = config.vhost ? `/api/queues/${v(config.vhost)}` : '/api/queues'
  const [overview, queues, nodes] = await Promise.all([
    api<RawOverview>(config, password, 'GET', `/api/overview?columns=${OVERVIEW_COLUMNS}`),
    api<RawQueue[]>(config, password, 'GET', `${queuesPath}?columns=${QUEUE_COLUMNS}`),
    api<RawNode[]>(config, password, 'GET', `/api/nodes?columns=${NODE_COLUMNS}`)
  ])
  return {
    overview: overview && typeof overview === 'object' ? overview : {},
    queues: Array.isArray(queues) ? queues : [],
    nodes: Array.isArray(nodes) ? nodes : []
  }
}

const list = async <T>(config: Config, password: string, path: string): Promise<T[]> => {
  const out = await api<T[]>(config, password, 'GET', path)
  return Array.isArray(out) ? out : []
}

/** Cluster-wide health fields, independent of the overview's vhost filter. */
export const listClusterNodes = (c: Config, p: string) =>
  list<ClusterNodeInput>(c, p, '/api/nodes')

export const listClusterQueues = (c: Config, p: string) =>
  list<ClusterQueueInput>(c, p, '/api/queues?columns=name,vhost,type,node,leader,members,online')

export const listConnections = (c: Config, p: string) =>
  list<Record<string, unknown>>(
    c,
    p,
    '/api/connections?columns=name,user,vhost,peer_host,peer_port,client_properties.connection_name,client_properties.product,state,channels,protocol,recv_oct_details.rate,send_oct_details.rate,connected_at,idle_since'
  )

export const listChannels = (c: Config, p: string) =>
  list<Record<string, unknown>>(
    c,
    p,
    '/api/channels?columns=name,user,vhost,connection_details.name,state,consumer_count,prefetch_count,messages_unacknowledged,message_stats.publish_details.rate,message_stats.deliver_get_details.rate,message_stats.ack_details.rate'
  )

export const listExchanges = (c: Config, p: string) =>
  list<Record<string, unknown>>(
    c,
    p,
    '/api/exchanges?columns=name,vhost,type,durable,auto_delete,internal,arguments,message_stats.publish_in_details.rate,message_stats.publish_out_details.rate'
  )

export const listVhosts = (c: Config, p: string) =>
  list<Record<string, unknown>>(c, p, '/api/vhosts?columns=name,messages,messages_ready,messages_unacknowledged')

/** One queue with its consumers and full stats. */
export const getQueue = (c: Config, p: string, vhost: string, queue: string) =>
  api<Record<string, unknown>>(c, p, 'GET', `/api/queues/${v(vhost)}/${n(queue)}`)

export const listQueueBindings = (c: Config, p: string, vhost: string, queue: string) =>
  list<Record<string, unknown>>(c, p, `/api/queues/${v(vhost)}/${n(queue)}/bindings`)

export const getVhost = (c: Config, p: string, vhost: string) =>
  api<Record<string, unknown>>(c, p, 'GET', `/api/vhosts/${v(vhost)}`)

/** Sets a vhost's tracing flag, sending its description, tags and default queue type back unchanged. */
export async function setVhostTracing(c: Config, p: string, vhost: string, tracing: boolean): Promise<void> {
  const info = await getVhost(c, p, vhost)
  const meta = info.metadata && typeof info.metadata === 'object' ? info.metadata as Record<string, unknown> : {}
  const body: Record<string, unknown> = { tracing }
  const description = info.description ?? meta.description
  const tags = info.tags ?? meta.tags
  if (typeof description === 'string') body.description = description
  if (Array.isArray(tags)) body.tags = tags.join(',')
  else if (typeof tags === 'string') body.tags = tags
  if (typeof info.default_queue_type === 'string') body.default_queue_type = info.default_queue_type
  await api(c, p, 'PUT', `/api/vhosts/${v(vhost)}`, body)
}

export const getExchange = (c: Config, p: string, vhost: string, exchange: string) =>
  api<Record<string, unknown>>(c, p, 'GET', `/api/exchanges/${v(vhost)}/${n(exchange || 'amq.default')}`)

export const listExchangeBindings = (c: Config, p: string, vhost: string, exchange: string) =>
  list<Record<string, unknown>>(c, p, `/api/exchanges/${v(vhost)}/${n(exchange || 'amq.default')}/bindings/source`)

export type PeekedMessage = {
  payload: string
  payload_encoding: 'string' | 'base64'
  payload_bytes: number
  redelivered: boolean
  exchange: string
  routing_key: string
  message_count: number
  properties: Record<string, unknown>
}

/**
 * The console's "Get messages". `requeue` true (default) puts them back (ack_requeue_true);
 * false removes them from the queue (ack_requeue_false).
 */
export async function getMessages(
  c: Config,
  p: string,
  vhost: string,
  queue: string,
  count: number,
  requeue = true,
  /** `max` raises the 100-message cap (search fetch); `truncate` null keeps whole payloads (redrive). */
  opts: { max?: number; truncate?: number | null } = {}
): Promise<PeekedMessage[]> {
  const truncate = opts.truncate === undefined ? 50000 : opts.truncate
  const out = await api<PeekedMessage[]>(c, p, 'POST', `/api/queues/${v(vhost)}/${n(queue)}/get`, {
    count: Math.max(1, Math.min(opts.max ?? 100, Math.floor(count) || 1)),
    ackmode: requeue ? 'ack_requeue_true' : 'ack_requeue_false',
    encoding: 'auto',
    ...(truncate === null ? {} : { truncate })
  })
  return Array.isArray(out) ? out : []
}

/** Queue names and arguments of one vhost (DLQ source detection). */
export const listVhostQueues = (c: Config, p: string, vhost: string) =>
  list<Record<string, unknown>>(c, p, `/api/queues/${v(vhost)}?columns=name,vhost,arguments,messages_ready`)

// ---------------------------------------------------------------------------
// Writes

export type PublishInput = {
  vhost: string
  /** Exchange name; '' or 'amq.default' is the default exchange (routing key = queue name). */
  exchange?: string
  routingKey: string
  payload: string
  /** 'string' (default) or 'base64'. */
  payloadEncoding?: 'string' | 'base64'
  contentType?: string
  headers?: Record<string, string | number | boolean>
  persistent?: boolean
  /** Other AMQP basic properties: correlation_id, message_id, reply_to, expiration, priority, type, app_id. */
  properties?: Record<string, string | number>
}

/** The console's "Publish message". `routed` is false when no queue took the message. */
export async function publish(c: Config, p: string, input: PublishInput): Promise<{ routed: boolean }> {
  if (!input.routingKey && !input.exchange) throw new ApiError('Give a queue or an exchange', null)
  const properties: Record<string, unknown> = {
    ...(input.properties ?? {}),
    delivery_mode: input.persistent === false ? 1 : 2
  }
  if (input.contentType) properties.content_type = input.contentType
  if (input.headers && Object.keys(input.headers).length) properties.headers = input.headers
  return publishRaw(c, p, input.vhost, input.exchange ?? '', input.routingKey, properties, input.payload, input.payloadEncoding ?? 'string')
}

/**
 * Publishes a message exactly as `/get` returned it: properties (headers included) pass through
 * untouched and the payload keeps its encoding. Used by redrive, so nothing is re-typed.
 */
export async function publishRaw(
  c: Config,
  p: string,
  vhost: string,
  exchange: string,
  routingKey: string,
  properties: Record<string, unknown>,
  payload: string,
  payloadEncoding: 'string' | 'base64'
): Promise<{ routed: boolean }> {
  const out = await api<{ routed?: boolean }>(c, p, 'POST', `/api/exchanges/${v(vhost)}/${n(exchange || 'amq.default')}/publish`, {
    properties, routing_key: routingKey, payload, payload_encoding: payloadEncoding
  })
  return { routed: out?.routed === true }
}

/** Sends a message straight to one queue through the default exchange. */
export const publishToQueue = (c: Config, p: string, input: Omit<PublishInput, 'exchange' | 'routingKey'> & { queue: string }) =>
  publish(c, p, { ...input, exchange: '', routingKey: input.queue })

export async function purgeQueue(c: Config, p: string, vhost: string, queue: string): Promise<void> {
  await api(c, p, 'DELETE', `/api/queues/${v(vhost)}/${n(queue)}/contents`)
}

export async function deleteQueue(
  c: Config,
  p: string,
  vhost: string,
  queue: string,
  opts: { ifEmpty?: boolean; ifUnused?: boolean } = {}
): Promise<void> {
  const q = new URLSearchParams()
  if (opts.ifEmpty) q.set('if-empty', 'true')
  if (opts.ifUnused) q.set('if-unused', 'true')
  const qs = q.toString()
  await api(c, p, 'DELETE', `/api/queues/${v(vhost)}/${n(queue)}${qs ? `?${qs}` : ''}`)
}

export async function declareQueue(
  c: Config,
  p: string,
  vhost: string,
  queue: string,
  body: { durable?: boolean; auto_delete?: boolean; arguments?: Record<string, unknown> } = {}
): Promise<void> {
  await api(c, p, 'PUT', `/api/queues/${v(vhost)}/${n(queue)}`, {
    durable: body.durable ?? true,
    auto_delete: body.auto_delete ?? false,
    arguments: body.arguments ?? {}
  })
}

export async function declareExchange(c: Config, p: string, input: DeclareExchangeRequest): Promise<void> {
  await api(c, p, 'PUT', `/api/exchanges/${v(input.vhost)}/${n(input.name)}`, {
    type: input.type, durable: input.durable, auto_delete: input.autoDelete, internal: input.internal, arguments: {}
  })
}

export async function deleteExchange(c: Config, p: string, input: DeleteExchangeRequest): Promise<void> {
  await api(c, p, 'DELETE', `/api/exchanges/${v(input.vhost)}/${n(input.name)}${input.ifUnused ? '?if-unused=true' : ''}`)
}

const bindingPath = (input: BindingTarget) =>
  `/api/bindings/${v(input.vhost)}/e/${n(input.source)}/${input.destinationType === 'queue' ? 'q' : 'e'}/${n(input.destination)}`

export async function bind(c: Config, p: string, input: BindRequest): Promise<void> {
  await api(c, p, 'POST', bindingPath(input), { routing_key: input.routingKey, arguments: input.arguments ?? {} })
}

export async function unbind(c: Config, p: string, input: UnbindRequest): Promise<void> {
  await api(c, p, 'DELETE', `${bindingPath(input)}/${n(input.propertiesKey)}`)
}

export async function closeConnection(c: Config, p: string, name: string): Promise<void> {
  await api(c, p, 'DELETE', `/api/connections/${n(name)}`)
}

// ---------------------------------------------------------------------------
// Shovels (rabbitmq_shovel + rabbitmq_shovel_management)

/** True when the shovel management plugin answers; 404/400 mean it is not enabled. */
export async function shovelsEnabled(c: Config, p: string): Promise<boolean> {
  try {
    await api(c, p, 'GET', '/api/shovels')
    return true
  } catch (error) {
    if (error instanceof ApiError && (error.status === 404 || error.status === 400)) return false
    throw error
  }
}

export type ShovelValue = Record<string, string | number | boolean>

export async function putShovel(c: Config, p: string, vhost: string, name: string, value: ShovelValue): Promise<void> {
  await api(c, p, 'PUT', `/api/parameters/shovel/${v(vhost)}/${n(name)}`, { value })
}

/** Deletes a dynamic shovel; one that already removed itself (404) is fine. */
export async function deleteShovel(c: Config, p: string, vhost: string, name: string): Promise<void> {
  try {
    await api(c, p, 'DELETE', `/api/parameters/shovel/${v(vhost)}/${n(name)}`)
  } catch (error) {
    if (!(error instanceof ApiError && error.status === 404)) throw error
  }
}

export const listShovels = (c: Config, p: string, vhost: string) =>
  list<Record<string, unknown>>(c, p, `/api/shovels/${v(vhost)}`)

// ---------------------------------------------------------------------------

function base64(text: string): string {
  let binary = ''
  for (const byte of new TextEncoder().encode(text)) binary += String.fromCharCode(byte)
  return btoa(binary)
}

function hostLabel(base: string): string {
  try {
    return new URL(base).host
  } catch {
    return base
  }
}

function reason(error: unknown): string {
  if (error instanceof Error) {
    if (error.name === 'TimeoutError') return `timed out after ${TIMEOUT_MS / 1000}s`
    const cause = (error as Error & { cause?: { code?: string; message?: string } }).cause
    return cause?.code ?? cause?.message ?? error.message
  }
  return String(error)
}

// ---------------------------------------------------------------------------
// Topology and Admin reads (src/handlers/topology.ts, src/handlers/admin.ts)

const scoped = (base: string, vhost?: string) => (vhost ? `${base}/${v(vhost)}` : base)

export const listShovelStatus = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, scoped('/api/shovels', vhost))

export const listFederationLinks = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, scoped('/api/federation-links', vhost))

export const listBindings = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${scoped('/api/bindings', vhost)}?columns=source,vhost,destination,destination_type,routing_key`)

export const listTopologyExchanges = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${scoped('/api/exchanges', vhost)}?columns=name,vhost,type,internal`)

export const listTopologyQueues = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${scoped('/api/queues', vhost)}?columns=name,vhost,arguments,messages,consumers`)

export const listAdminVhosts = (c: Config, p: string) =>
  list<Record<string, unknown>>(c, p, '/api/vhosts?columns=name,messages,messages_ready,messages_unacknowledged,tracing,default_queue_type,metadata')

/** Users without password hashes: the column filter asks only for name and tags. */
export const listUsers = (c: Config, p: string) => list<Record<string, unknown>>(c, p, '/api/users?columns=name,tags')

export const listPermissions = (c: Config, p: string) => list<Record<string, unknown>>(c, p, '/api/permissions')

export const listPolicies = (c: Config, p: string) => list<Record<string, unknown>>(c, p, '/api/policies')

export async function putPolicy(c: Config, p: string, input: import('./protocol-admin').PutPolicyRequest): Promise<void> {
  await api(c, p, 'PUT', `/api/policies/${v(input.vhost)}/${n(input.name)}`, {
    pattern: input.pattern, 'apply-to': input.applyTo, priority: input.priority, definition: input.definition
  })
}

export async function deletePolicy(c: Config, p: string, input: import('./protocol-admin').PolicyTarget): Promise<void> {
  await api(c, p, 'DELETE', `/api/policies/${v(input.vhost)}/${n(input.name)}`)
}

export const listFeatureFlags = (c: Config, p: string) =>
  list<Record<string, unknown>>(c, p, '/api/feature-flags?columns=name,state,stability,desc')

export const getOverviewInfo = (c: Config, p: string) =>
  api<Record<string, unknown>>(c, p, 'GET', '/api/overview?columns=cluster_name,node,rabbitmq_version,erlang_version,management_version')

export const listNodeInfo = (c: Config, p: string) =>
  list<Record<string, unknown>>(c, p, '/api/nodes?columns=name,type,running,uptime,rabbitmq_version,erlang_version,enabled_plugins,applications')

// ---------------------------------------------------------------------------
// Live tap (src/tap.ts)

/** Binds a queue to an exchange with a routing key and optional binding arguments. */
export async function bindQueue(c: Config, p: string, vhost: string, exchange: string, queue: string, routingKey: string, args: Record<string, unknown> = {}): Promise<void> {
  await api(c, p, 'POST', `/api/bindings/${v(vhost)}/e/${n(exchange)}/q/${n(queue)}`, { routing_key: routingKey, arguments: args })
}

// ---------------------------------------------------------------------------
// Live flow reads (src/handlers/flow.ts): column-filtered lists, one tick each

export const getRatesMode = (c: Config, p: string) =>
  api<Record<string, unknown>>(c, p, 'GET', '/api/overview?columns=rates_mode,rabbitmq_version')

export const listFlowQueues = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${scoped('/api/queues', vhost)}?columns=name,vhost,messages,messages_ready,messages_unacknowledged,consumers,arguments,message_stats.publish_details.rate,message_stats.deliver_get_details.rate`)

export const listFlowExchanges = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${scoped('/api/exchanges', vhost)}?columns=name,vhost,type,internal,message_stats.publish_in_details.rate,message_stats.publish_out_details.rate`)

export const listFlowChannels = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${vhost ? `/api/vhosts/${v(vhost)}/channels` : '/api/channels'}?columns=name,vhost,connection_details.name,message_stats.publish_details.rate`)

export const listFlowConnections = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${vhost ? `/api/vhosts/${v(vhost)}/connections` : '/api/connections'}?columns=name,user,peer_host,client_properties.connection_name,client_properties.product`)

export const listFlowConsumers = (c: Config, p: string, vhost?: string) =>
  list<Record<string, unknown>>(c, p, `${scoped('/api/consumers', vhost)}?columns=queue.name,queue.vhost,channel_details.name,channel_details.connection_name`)
