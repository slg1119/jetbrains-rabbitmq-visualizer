// RabbitMQ tools for the MCP server. They use the same settings, password, client functions and
// write guard (`mutate`: readOnly refusal, error mapping, poll afterwards) as the panel handlers.
import type { Config, QueueRow, Snapshot } from '../model'
import { buildRows } from '../model'
import { api, ApiError, getMessages, getQueue, listQueueBindings, publish } from '../client'
import { queueDetail } from '../console-model'
import { PROPERTY_KEYS, utf8Bytes, type HeaderValue } from '../actions'
import { MAX_REDRIVE, truncateUtf8, type RedriveCount } from '../message-tools'
import { toPeek } from '../handlers/index'
import { readCluster, readDlqSummary, DEFAULT_DLQ_SUMMARY_COUNT } from '../handlers/cluster'
import { redrive, redriveTargets } from '../handlers/redrive'
import type { Tool } from './router'
import { clientApi, defaultTapEngine, MAX_TAP_POLL, type TapEngine } from '../tap'
import type { TapMessage } from '../protocol-tap'

export type ToolDeps = {
  /** Current settings and password (the worker's loadConnection). */
  connection: () => Promise<{ config: Config; password: string; readOnly: boolean }>
  /** The worker's write guard: refused when readOnly, API errors mapped, then a poll. */
  mutate: <T>(action: string, run: (config: Config, password: string) => Promise<T>) => Promise<T>
  /** A fresh status snapshot (the worker's poll). */
  snapshot: () => Promise<Snapshot>
  /** The mcpAllowWrites setting. */
  allowWrites: () => Promise<boolean>
  /** Live taps (rabbitmq_tap); defaults to the worker's shared engine. Tests pass their own and a short tick. */
  taps?: TapEngine
  tapTickMs?: number
}

export const PEEK_PAYLOAD_BYTES = 4096
export const MAX_MCP_PEEK = 50
export const MAX_LIST = 500
export const DEFAULT_LIST = 50
export const MAX_MCP_PUBLISH_BYTES = 512 * 1024
export const MAX_TAP_SECONDS = 30

const QUEUE_COLUMNS = 'name,vhost,type,durable,auto_delete,messages,messages_ready,messages_unacknowledged,consumers,state,arguments,message_stats'

/** A refusal or bad argument: its message is shown to the agent as the tool result. */
export class ToolError extends Error {}

// ---------------------------------------------------------------------------
// Argument helpers

function optString(args: Record<string, unknown>, key: string): string | undefined {
  const value = args[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'string') throw new ToolError(`${key} must be a string.`)
  return value
}

function reqString(args: Record<string, unknown>, key: string): string {
  const value = optString(args, key)
  if (value === undefined || !value.trim()) throw new ToolError(`${key} is required (a non-empty string).`)
  return value
}

function optBool(args: Record<string, unknown>, key: string): boolean | undefined {
  const value = args[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'boolean') throw new ToolError(`${key} must be true or false.`)
  return value
}

function optInt(args: Record<string, unknown>, key: string, min: number, max: number): number | undefined {
  const value = args[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'number' || !Number.isInteger(value) || value < min || value > max) {
    throw new ToolError(`${key} must be a whole number from ${min} to ${max}.`)
  }
  return value
}

function optRecord<T>(args: Record<string, unknown>, key: string, valid: (v: unknown) => v is T, what: string): Record<string, T> | undefined {
  const value = args[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'object' || Array.isArray(value)) throw new ToolError(`${key} must be an object.`)
  for (const [k, v] of Object.entries(value)) {
    if (!valid(v)) throw new ToolError(`${key}.${k} must be ${what}.`)
  }
  return value as Record<string, T>
}

const isHeaderValue = (v: unknown): v is HeaderValue => typeof v === 'string' || typeof v === 'boolean' || (typeof v === 'number' && Number.isFinite(v))
const isPropertyValue = (v: unknown): v is string | number => typeof v === 'string' || (typeof v === 'number' && Number.isFinite(v))

/** The vhost argument, else the vhost setting, else "/". */
const vhostOf = (args: Record<string, unknown>, config: Config) => optString(args, 'vhost') || config.vhost || '/'

const round = (n: number) => Math.round(n * 100) / 100

function queueSummary(row: QueueRow) {
  return {
    vhost: row.vhost, name: row.name, messages: row.messages, ready: row.ready, unacked: row.unacked,
    consumers: row.consumers, state: row.state, publishRate: round(row.publishRate), deliverRate: round(row.deliverRate),
    ...(row.isDlq ? { isDlq: true } : {})
  }
}

/** Management API errors in plain words; everything else passes through. */
export function readable(error: unknown): unknown {
  if (!(error instanceof ApiError)) return error
  const s = error.status
  const hint = s === 404 ? 'Not found (check the queue name and vhost)' : s === 403 ? 'Permission denied for this RabbitMQ user' :
    s === 401 ? 'Authentication failed (check the username and password in the plugin settings)' : s === 400 ? 'Rejected by RabbitMQ' :
    s === null ? 'RabbitMQ is unreachable' : 'RabbitMQ returned an error'
  return new ToolError(`${hint}. ${error.message}`)
}

async function guardWrites(deps: ToolDeps, action: string): Promise<void> {
  const { readOnly } = await deps.connection()
  if (readOnly) throw new ToolError(`${action} is disabled: the RabbitMQ Visualizer readOnly setting is on.`)
  if (!await deps.allowWrites()) throw new ToolError(`${action} is disabled: the RabbitMQ Visualizer setting "Let agents publish and redrive through the MCP server" (mcpAllowWrites) is off.`)
}

// ---------------------------------------------------------------------------
// Tools

const vhostProp = { type: 'string', description: 'Virtual host. Defaults to the plugin\'s vhost setting, else "/".' }

export function createTools(deps: ToolDeps): Tool[] {
  return tools(deps).map(tool => ({ ...tool, run: args => tool.run(args).catch(error => { throw readable(error) }) }))
}

function tools(deps: ToolDeps): Tool[] {
  return [
    {
      name: 'rabbitmq_overview',
      title: 'RabbitMQ overview',
      description: 'Status snapshot of the RabbitMQ broker the RabbitMQ Visualizer plugin watches: alert level and reasons, totals (messages, ready, unacked, publish/deliver rates, consumers), object counts, node alarms, dead-letter queues holding messages, queues without consumers, the largest queues and the user\'s watched queues. Honors the plugin\'s vhost and queue-regex settings.',
      inputSchema: { type: 'object', properties: {}, additionalProperties: false },
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
      run: async () => {
        const [s, { config }] = await Promise.all([deps.snapshot(), deps.connection()])
        if (s.status === 'error') throw new ToolError(`RabbitMQ is unreachable or refused the request: ${s.error ?? 'unknown error'}`)
        return {
          status: s.status, url: s.url, cluster: s.cluster, version: s.version,
          fetchedAt: s.fetchedAt ? new Date(s.fetchedAt).toISOString() : null,
          filters: { vhost: config.vhost || '(all)', queueRegex: config.queueFilter || null, thresholdMetric: s.metric, warnAt: config.warnAt, dangerAt: config.dangerAt },
          level: s.level, reasons: s.reasons,
          totals: { ...s.totals, publishRate: round(s.totals.publishRate), deliverRate: round(s.totals.deliverRate) },
          objects: s.objects, queueCount: s.queueCount,
          nodes: s.nodes.map(n => ({ name: n.name, running: n.running, memAlarm: n.memAlarm, diskAlarm: n.diskAlarm, memUsedPct: n.memLimit ? Math.round(n.memUsed / n.memLimit * 100) : null })),
          dlq: { ...s.dlq, nonEmpty: s.queues.filter(q => q.isDlq && q.messages > 0).slice(0, 20).map(q => ({ vhost: q.vhost, name: q.name, messages: q.messages })) },
          stalled: { ...s.stalled, top: s.queues.filter(q => !q.isDlq && q.messages > 0 && q.consumers === 0).slice(0, 10).map(q => ({ vhost: q.vhost, name: q.name, messages: q.messages })) },
          topQueues: s.queues.slice(0, 10).map(queueSummary),
          ...(s.watched.length ? {
            watched: s.watched.map(w => ({
              vhost: w.vhost, name: w.name, exists: w.row !== null, value: w.value, level: w.level, reasons: w.reasons,
              consumers: w.row?.consumers ?? null, warnAt: w.warnAt ?? null, dangerAt: w.dangerAt ?? null
            }))
          } : {})
        }
      }
    },
    {
      name: 'rabbitmq_cluster',
      title: 'RabbitMQ cluster health',
      description: 'Read-only cluster health across virtual hosts: plain-English warnings, node resource usage and alarms, partitions, quorum queues with offline members or missing leaders, and leader imbalance.',
      inputSchema: { type: 'object', properties: {}, additionalProperties: false },
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
      run: async () => {
        const { config, password } = await deps.connection()
        const { warnings, ...view } = await readCluster(config, password)
        return { warnings, ...view }
      }
    },
    {
      name: 'rabbitmq_dlq_summary',
      title: 'Summarize dead-letter messages',
      description: `Read-only summary of the latest x-death entries of up to ${DEFAULT_DLQ_SUMMARY_COUNT} messages: reasons, source queues and exchanges, counts and timestamps. Reads with requeue (nothing intentionally removed; RabbitMQ may mark messages redelivered or reorder them). Refused when the plugin's readOnly setting is on.`,
      inputSchema: {
        type: 'object', properties: { vhost: vhostProp, queue: { type: 'string', description: 'Dead-letter queue name.' } },
        required: ['queue'], additionalProperties: false
      },
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
      run: async args => {
        const queue = reqString(args, 'queue')
        const { config } = await deps.connection()
        const vhost = vhostOf(args, config)
        return deps.mutate('Summarize dead-letter messages', (c, p) => readDlqSummary(c, p, { vhost, queue }))
      }
    },
    {
      name: 'rabbitmq_list_queues',
      title: 'List RabbitMQ queues',
      description: 'Lists queues, largest first, with message counts (total, ready, unacked), consumers, state and publish/deliver rates per second. Dead-letter queues are marked isDlq.',
      inputSchema: {
        type: 'object',
        properties: {
          filter: { type: 'string', description: 'Case-insensitive regular expression on the queue name.' },
          vhost: { type: 'string', description: 'Only this virtual host. Defaults to the plugin\'s vhost setting, else every vhost.' },
          nonEmptyOnly: { type: 'boolean', description: 'Only queues holding messages.', default: false },
          limit: { type: 'integer', minimum: 1, maximum: MAX_LIST, default: DEFAULT_LIST, description: 'Most queues to return.' }
        },
        additionalProperties: false
      },
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
      run: async args => {
        const { config, password } = await deps.connection()
        const source = optString(args, 'filter')
        let filter: RegExp | null = null
        if (source) {
          try { filter = new RegExp(source, 'i') }
          catch (error) { throw new ToolError(`filter is not a valid regular expression: ${error instanceof Error ? error.message : String(error)}`) }
        }
        const vhost = optString(args, 'vhost') || config.vhost
        const nonEmptyOnly = optBool(args, 'nonEmptyOnly') ?? false
        const limit = optInt(args, 'limit', 1, MAX_LIST) ?? DEFAULT_LIST
        const path = `${vhost ? `/api/queues/${encodeURIComponent(vhost)}` : '/api/queues'}?columns=${QUEUE_COLUMNS}`
        const raw = await api<unknown>(config, password, 'GET', path)
        const rows = buildRows(Array.isArray(raw) ? raw : [], config, false)
          .filter(row => (!vhost || row.vhost === vhost) && (!filter || filter.test(row.name)) && (!nonEmptyOnly || row.messages > 0))
          .sort((a, b) => b.messages - a.messages || a.vhost.localeCompare(b.vhost) || a.name.localeCompare(b.name))
        return { vhost: vhost || '(all)', matched: rows.length, returned: Math.min(limit, rows.length), truncated: rows.length > limit, queues: rows.slice(0, limit).map(queueSummary) }
      }
    },
    {
      name: 'rabbitmq_get_queue',
      title: 'Get a RabbitMQ queue',
      description: 'Details of one queue: type, durability, arguments, policy, message counts, rates, memory, consumers (tag, channel, prefetch, ack mode) and bindings.',
      inputSchema: {
        type: 'object',
        properties: { vhost: vhostProp, name: { type: 'string', description: 'Queue name.' } },
        required: ['name'],
        additionalProperties: false
      },
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
      run: async args => {
        const { config, password } = await deps.connection()
        const name = reqString(args, 'name')
        const vhost = vhostOf(args, config)
        const [row, bindings] = await Promise.all([getQueue(config, password, vhost, name), listQueueBindings(config, password, vhost, name)])
        return queueDetail(row ?? {}, bindings)
      }
    },
    {
      name: 'rabbitmq_peek_messages',
      title: 'Peek at RabbitMQ messages',
      description: `Reads up to ${MAX_MCP_PEEK} messages from the head of a queue and puts them straight back (requeue mode: nothing is removed, but RabbitMQ marks them redelivered and may reorder them). Payloads are cut to ${PEEK_PAYLOAD_BYTES / 1024} KiB each; "bytes" is the full size. Refused when the plugin's readOnly setting is on.`,
      inputSchema: {
        type: 'object',
        properties: {
          vhost: vhostProp,
          queue: { type: 'string', description: 'Queue name.' },
          count: { type: 'integer', minimum: 1, maximum: MAX_MCP_PEEK, default: 5, description: 'How many messages to read.' }
        },
        required: ['queue'],
        additionalProperties: false
      },
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
      run: async args => {
        const { config } = await deps.connection()
        const queue = reqString(args, 'queue')
        const vhost = vhostOf(args, config)
        const count = optInt(args, 'count', 1, MAX_MCP_PEEK) ?? 5
        return deps.mutate(`Peek at "${queue}"`, async (c, p) => {
          const raw = await getMessages(c, p, vhost, queue, count, true, { truncate: PEEK_PAYLOAD_BYTES })
          const messages = raw.map(toPeek).map(m => {
            const cut = m.encoding === 'string' ? truncateUtf8(m.payload, PEEK_PAYLOAD_BYTES) : { text: m.payload, truncated: false }
            const { remaining: _remaining, ...rest } = m
            return { ...rest, payload: cut.text, truncated: cut.truncated || m.bytes > PEEK_PAYLOAD_BYTES }
          })
          const last = raw.at(-1)
          // The server counts down as it hands messages out; requeued ones go back, so they count again.
          const remaining = last && typeof last.message_count === 'number' ? last.message_count + raw.length : 0
          return { vhost, queue, returned: messages.length, queueDepth: remaining, messages }
        })
      }
    },
    {
      name: 'rabbitmq_publish',
      title: 'Publish a RabbitMQ message',
      description: 'Publishes one message: to a queue (via the default exchange) with "queue", or to an exchange with "exchange" and "routing_key". Answers whether RabbitMQ routed it to at least one queue. Refused when the plugin\'s readOnly setting is on or mcpAllowWrites is off.',
      inputSchema: {
        type: 'object',
        properties: {
          vhost: vhostProp,
          queue: { type: 'string', description: 'Target queue (default exchange, routing key = queue name). Give this or exchange/routing_key.' },
          exchange: { type: 'string', description: 'Exchange name; empty or omitted is the default exchange.' },
          routing_key: { type: 'string', description: 'Routing key (with the default exchange, the queue name).' },
          payload: { type: 'string', description: 'Message body (UTF-8 text).' },
          content_type: { type: 'string', description: 'content_type property, e.g. application/json.' },
          headers: { type: 'object', additionalProperties: { type: ['string', 'number', 'boolean'] }, description: 'Message headers.' },
          properties: {
            type: 'object',
            description: `Other AMQP properties: ${PROPERTY_KEYS.filter(k => k !== 'content_type').join(', ')}.`,
            properties: Object.fromEntries(PROPERTY_KEYS.filter(k => k !== 'content_type').map(k => [k, { type: k === 'priority' ? 'integer' : 'string' }])),
            additionalProperties: false
          },
          persistent: { type: 'boolean', default: true, description: 'Delivery mode 2 (persistent) when true, 1 when false.' }
        },
        required: ['payload'],
        additionalProperties: false
      },
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
      run: async args => {
        const queue = optString(args, 'queue')
        let exchange = optString(args, 'exchange') ?? ''
        let routingKey = optString(args, 'routing_key') ?? ''
        if (queue !== undefined) {
          if (!queue.trim()) throw new ToolError('queue must be a non-empty string.')
          if (exchange || routingKey) throw new ToolError('Give either queue, or exchange and routing_key, not both.')
          routingKey = queue
        } else if (!exchange && !routingKey) {
          throw new ToolError('Give a queue, or an exchange and routing_key (for the default exchange, the routing key is the queue name).')
        }
        if (exchange === 'amq.default') exchange = ''
        const payload = optString(args, 'payload')
        if (payload === undefined) throw new ToolError('payload is required (a string).')
        if (utf8Bytes(payload) > MAX_MCP_PUBLISH_BYTES) throw new ToolError(`payload is over ${MAX_MCP_PUBLISH_BYTES / 1024} KiB.`)
        const contentType = optString(args, 'content_type')
        const headers = optRecord(args, 'headers', isHeaderValue, 'a string, number or boolean')
        const properties = optRecord(args, 'properties', isPropertyValue, 'a string or number')
        for (const key of Object.keys(properties ?? {})) {
          if (key === 'content_type') throw new ToolError('Use content_type, not properties.content_type.')
          if (!(PROPERTY_KEYS as readonly string[]).includes(key)) throw new ToolError(`Unknown property "${key}"; allowed: ${PROPERTY_KEYS.filter(k => k !== 'content_type').join(', ')}.`)
        }
        const persistent = optBool(args, 'persistent') ?? true
        await guardWrites(deps, 'Publish')
        const { config } = await deps.connection()
        const vhost = vhostOf(args, config)
        return deps.mutate('Publish', async (c, p) => {
          const answer = await publish(c, p, { vhost, exchange, routingKey, payload, contentType, headers, properties, persistent })
          return {
            routed: answer.routed, vhost, exchange: exchange || '(default)', routing_key: routingKey,
            ...(answer.routed ? {} : { warning: 'RabbitMQ did not route the message to any queue; it was dropped.' })
          }
        })
      }
    },
    {
      name: 'rabbitmq_redrive_dlq',
      title: 'Redrive a dead-letter queue',
      description: `Moves messages from a queue (usually a dead-letter queue) to another queue, by default the DLQ's detected source (the queue whose x-dead-letter-routing-key names it, else its name without the DLQ suffix). count is a number (1–${MAX_REDRIVE}) or "all" (default). strip_x_death (default true) removes x-death / x-first-death-* / x-last-death-* headers. Messages that fail to move are sent back to the source queue. Refused when the plugin's readOnly setting is on or mcpAllowWrites is off.`,
      inputSchema: {
        type: 'object',
        properties: {
          vhost: vhostProp,
          from: { type: 'string', description: 'Queue to take messages from (the DLQ).' },
          to: { type: 'string', description: 'Queue to move them to. Defaults to the detected source of the DLQ.' },
          count: { oneOf: [{ type: 'integer', minimum: 1, maximum: MAX_REDRIVE }, { type: 'string', enum: ['all'] }], default: 'all', description: 'How many messages to move.' },
          strip_x_death: { type: 'boolean', default: true, description: 'Remove dead-letter headers before republishing.' }
        },
        required: ['from'],
        additionalProperties: false
      },
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
      run: async args => {
        const from = reqString(args, 'from')
        let to = optString(args, 'to')
        const rawCount = args.count
        let count: RedriveCount
        if (rawCount === undefined || rawCount === null || rawCount === 'all') count = 'all'
        else if (typeof rawCount === 'number' && Number.isInteger(rawCount) && rawCount >= 1 && rawCount <= MAX_REDRIVE) count = rawCount
        else throw new ToolError(`count must be "all" or a whole number from 1 to ${MAX_REDRIVE}.`)
        const stripXDeath = optBool(args, 'strip_x_death') ?? true
        await guardWrites(deps, 'Redrive')
        const { config, password } = await deps.connection()
        const vhost = vhostOf(args, config)
        if (!to?.trim()) {
          const targets = await redriveTargets(config, password, vhost, from)
          if (!targets.suggested) throw new ToolError(`No source queue detected for "${from}" in vhost "${vhost}"; pass "to".`)
          to = targets.suggested
        }
        if (to === from) throw new ToolError('Source and target are the same queue.')
        const target = to
        const result = await deps.mutate(`Redrive from "${from}" to "${target}"`, (c, p) => redrive(c, p, { vhost, from, to: target, count, stripXDeath }))
        return { vhost, from, to: target, ...result }
      }
    },
    {
      name: 'rabbitmq_tap',
      title: 'Watch RabbitMQ messages live',
      description: `Copies the messages that reach an exchange or a queue for a few seconds (at most ${MAX_TAP_SECONDS}) and returns them, newest last. It binds a temporary queue orca.tap.* the same way as the target, so consumers are not affected; the temporary queue is deleted afterwards. A queue's messages are copied through its exchange bindings: ones published straight to the queue via the default exchange are not seen. For an exchange, routing_key narrows what is copied (default: everything the exchange routes; for a headers exchange a JSON match). Payloads are cut to ${PEEK_PAYLOAD_BYTES / 1024} KiB each. Refused when the plugin's readOnly setting is on or mcpAllowWrites is off.`,
      inputSchema: {
        type: 'object',
        properties: {
          vhost: vhostProp,
          exchange: { type: 'string', description: 'Exchange to watch. Give this or queue.' },
          queue: { type: 'string', description: 'Queue to watch (through its bindings). Give this or exchange.' },
          routing_key: { type: 'string', description: 'For an exchange: the binding key of the copy, e.g. order.* on a topic exchange.' },
          seconds: { type: 'integer', minimum: 1, maximum: MAX_TAP_SECONDS, default: 10, description: 'How long to watch.' },
          max_messages: { type: 'integer', minimum: 1, maximum: MAX_TAP_POLL, default: 50, description: 'Stop early after this many messages.' }
        },
        additionalProperties: false
      },
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
      run: async args => {
        const exchange = optString(args, 'exchange')
        const queue = optString(args, 'queue')
        if ((exchange === undefined) === (queue === undefined)) throw new ToolError('Give either exchange or queue.')
        if (queue !== undefined && !queue.trim()) throw new ToolError('queue must be a non-empty string.')
        const routingKey = optString(args, 'routing_key')
        if (routingKey !== undefined && queue !== undefined) throw new ToolError('routing_key applies to an exchange only; a queue is copied through all its bindings.')
        const seconds = optInt(args, 'seconds', 1, MAX_TAP_SECONDS) ?? 10
        const max = optInt(args, 'max_messages', 1, MAX_TAP_POLL) ?? 50
        await guardWrites(deps, 'Live tap')
        const { config } = await deps.connection()
        const vhost = vhostOf(args, config)
        const engine = deps.taps ?? defaultTapEngine
        const tick = deps.tapTickMs ?? 1000
        const target = exchange !== undefined ? { vhost, exchange, ...(routingKey !== undefined ? { routingKey } : {}) } : { vhost, queue: queue as string }
        return deps.mutate(`Live tap on ${exchange !== undefined ? `exchange "${exchange}"` : `queue "${queue}"`}`, async (c, p) => {
          const started = await engine.start(target, clientApi(c, p))
          const got: TapMessage[] = []
          let dropped = 0, ended = false
          const deadline = Date.now() + seconds * 1000
          try {
            for (;;) {
              await new Promise(resolve => setTimeout(resolve, Math.max(0, Math.min(tick, deadline - Date.now()))))
              const r = await engine.poll(started.tapId, Math.min(MAX_TAP_POLL, max - got.length))
              got.push(...r.messages)
              dropped += r.dropped
              if (!r.active) { ended = true; break }
              if (got.length >= max || Date.now() >= deadline) break
            }
          } finally {
            await engine.stop(started.tapId).catch(() => {})
          }
          return {
            vhost, ...(exchange !== undefined ? { exchange: exchange || '(default)', ...(routingKey !== undefined ? { routing_key: routingKey } : {}) } : { queue }),
            tapQueue: started.queue, bindingsCopied: started.bindings, seconds, returned: got.length, dropped,
            ...(ended ? { warning: 'The temporary queue disappeared before the time was up.' } : {}),
            messages: got.slice(0, max).map(m => {
              const cut = m.payloadEncoding === 'string' ? truncateUtf8(m.payload, PEEK_PAYLOAD_BYTES) : { text: m.payload, truncated: false }
              return {
                at: new Date(m.ts).toISOString(), exchange: m.exchange || '(default)', routingKey: m.routingKey, redelivered: m.redelivered,
                properties: m.properties, payloadEncoding: m.payloadEncoding, bytes: m.bytes, payload: cut.text,
                truncated: m.truncated || cut.truncated || m.bytes > PEEK_PAYLOAD_BYTES
              }
            })
          }
        })
      }
    }
  ]
}
