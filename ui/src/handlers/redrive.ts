// DLQ redrive: moves messages from one queue to another, broker-side with a dynamic shovel when the
// shovel plugin is on (and x-death headers may stay), else by get (ack) + republish in small batches.
import type { Config } from '../model'
import {
  getQueue, getMessages, publishRaw, listVhostQueues, shovelsEnabled, putShovel, deleteShovel, listShovels,
  type PeekedMessage
} from '../client'
import {
  detectDlqSource, stripDeathHeaders, MAX_REDRIVE, REDRIVE_BATCH,
  type RedriveCount, type RedriveResult, type RedriveTargets
} from '../message-tools'

export type RedriveTiming = { pollMs: number; maxWaitMs: number }
const DEFAULT_TIMING: RedriveTiming = { pollMs: 500, maxWaitMs: 100_000 }

type Job = { vhost: string; destinationVhost?: string; from: string; to: string; count: RedriveCount; stripXDeath: boolean; signal?: AbortSignal }

const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : 0
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))
const message = (e: unknown) => e instanceof Error ? e.message : String(e)

export async function redriveTargets(c: Config, p: string, vhost: string, queue: string): Promise<RedriveTargets> {
  const [queues, shovel] = await Promise.all([listVhostQueues(c, p, vhost), shovelsEnabled(c, p).catch(() => false)])
  const infos = queues.map(q => ({ name: typeof q.name === 'string' ? q.name : '', vhost: typeof q.vhost === 'string' ? q.vhost : vhost, arguments: q.arguments }))
    .filter(q => q.name)
  const found = detectDlqSource(infos, vhost, queue)
  return {
    queues: infos.map(q => q.name).filter(name => name !== queue).sort((a, b) => a.localeCompare(b)),
    suggested: found?.name ?? null,
    reason: found?.reason ?? null,
    shovel
  }
}

/** Runs one redrive. Throws only before any message moved (bad target, unreachable broker). */
export async function redrive(c: Config, p: string, job: Job, timing: RedriveTiming = DEFAULT_TIMING): Promise<RedriveResult> {
  if (job.from === job.to && (job.destinationVhost ?? job.vhost) === job.vhost) throw Object.assign(new Error('Source and target are the same queue.'), { code: 'invalid_params' })
  // Both queues must exist: an unroutable publish would drop the message.
  await getQueue(c, p, job.destinationVhost ?? job.vhost, job.to)
  const source = await getQueue(c, p, job.vhost, job.from)
  if (!job.stripXDeath && await shovelsEnabled(c, p)) return shovel(c, p, job, num(source?.messages_ready), timing)
  return republish(c, p, job)
}

async function republish(c: Config, p: string, job: Job): Promise<RedriveResult> {
  const limit = job.count === 'all' ? MAX_REDRIVE : Math.min(MAX_REDRIVE, job.count)
  const result: RedriveResult = { moved: 0, failed: 0, returned: 0, method: 'republish' }
  while (result.moved < limit) {
    if (job.signal?.aborted) {
      result.error = 'the request was cancelled; stopped between batches'
      break
    }
    const want = Math.min(REDRIVE_BATCH, limit - result.moved)
    // Whole payloads (no truncate): the copy we republish must be the message itself.
    let batch: PeekedMessage[]
    try {
      batch = await getMessages(c, p, job.vhost, job.from, want, false, { truncate: null })
    } catch (error) {
      if (result.moved === 0) throw error
      result.error = message(error)
      break
    }
    if (batch.length === 0) break
    for (let i = 0; i < batch.length; i++) {
      const m = batch[i]
      let problem: string | null = null
      try {
        const answer = await publishRaw(c, p, job.destinationVhost ?? job.vhost, '', job.to, outgoing(m, job.stripXDeath), m.payload, encodingOf(m))
        if (!answer.routed) problem = `RabbitMQ did not route a message to "${job.to}"`
      } catch (error) {
        problem = message(error)
      }
      if (problem === null) {
        result.moved++
        continue
      }
      // Never lose a message: everything fetched but not moved goes back to the source queue.
      const rest = batch.slice(i)
      result.failed += rest.length
      result.returned += await sendBack(c, p, job, rest)
      result.error = problem
      return result
    }
    if (batch.length < want) break
  }
  return result
}

/** Puts messages back on the source queue as they were (x-death kept). Answers how many made it. */
async function sendBack(c: Config, p: string, job: Job, messages: PeekedMessage[]): Promise<number> {
  let returned = 0
  for (const m of messages) {
    try {
      const answer = await publishRaw(c, p, job.vhost, '', job.from, props(m), m.payload, encodingOf(m))
      if (answer.routed) returned++
    } catch {
      // counted as not returned; the result says so
    }
  }
  return returned
}

function props(m: PeekedMessage): Record<string, unknown> {
  return m.properties && typeof m.properties === 'object' && !Array.isArray(m.properties) ? m.properties : {}
}

function outgoing(m: PeekedMessage, strip: boolean): Record<string, unknown> {
  return strip ? stripDeathHeaders(props(m)) : { ...props(m) }
}

const encodingOf = (m: PeekedMessage): 'string' | 'base64' => m.payload_encoding === 'base64' ? 'base64' : 'string'

async function shovel(c: Config, p: string, job: Job, ready: number, timing: RedriveTiming): Promise<RedriveResult> {
  const result: RedriveResult = { moved: 0, failed: 0, returned: 0, method: 'shovel' }
  // A shovel with src-delete-after N waits for N messages, so never ask for more than are there.
  const count = job.count === 'all' ? ready : Math.min(job.count, ready)
  if (count <= 0) return result
  const name = `orca-redrive-${job.from}-${Date.now().toString(36)}`
  const uri = `amqp:///${encodeURIComponent(job.vhost || '/')}`
  const destinationUri = `amqp:///${encodeURIComponent((job.destinationVhost ?? job.vhost) || '/')}`
  await putShovel(c, p, job.vhost, name, {
    'src-protocol': 'amqp091', 'src-uri': uri, 'src-queue': job.from,
    'dest-protocol': 'amqp091', 'dest-uri': destinationUri, 'dest-queue': job.to,
    'src-delete-after': job.count === 'all' ? 'queue-length' : count,
    'ack-mode': 'on-confirm'
  })
  const started = Date.now()
  try {
    for (;;) {
      await sleep(timing.pollMs)
      const shovels = await listShovels(c, p, job.vhost).catch(() => null)
      const mine = shovels?.find(s => s.name === name)
      if (shovels && (!mine || mine.state === 'terminated')) break
      if (Date.now() - started > timing.maxWaitMs || job.signal?.aborted) {
        result.error = `the shovel did not finish within ${Math.round(timing.maxWaitMs / 1000)} s; it was stopped (moved messages are safe)`
        break
      }
    }
  } finally {
    await deleteShovel(c, p, job.vhost, name).catch(error => {
      result.error = `${result.error ? result.error + '; ' : ''}could not delete shovel "${name}": ${message(error)}`
    })
  }
  const after = await getQueue(c, p, job.vhost, job.from).catch(() => null)
  result.moved = after ? Math.max(0, Math.min(count, ready - num(after.messages_ready))) : count
  return result
}
