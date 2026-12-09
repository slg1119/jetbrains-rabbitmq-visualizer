import { utf8Bytes } from '../actions'
import { SQS_CAPABILITIES, type BrokerProvider, type BrokerPublishInput, type QueueOptions } from '../broker/provider'
import type { PeekedMessage } from '../client'
import { queueDetail } from '../console-model'
import type { RedriveResult, RedriveTargets } from '../message-tools'
import type { RawQueue } from '../model'
import type { MoveTask, MoveTaskStartRequest, PeekGuard, SqsMessageInfo, SqsQueueInfo } from '../protocol-sqs'
import { sqsClient, SqsError, type FetchLike } from './client'
import type { CredentialProvider } from './credentials'

export type SqsConnectionConfig = { region: string; endpoint?: string; queuePrefix?: string; cloudwatchRates: boolean }

export interface SqsProvider extends BrokerProvider {
  readonly kind: 'sqs'
  peekGuard(queue: string): Promise<PeekGuard>
  redriveTargets(queue: string): Promise<RedriveTargets>
  redrive(input: { from: string; to?: string; maxPerSecond?: number }): Promise<RedriveResult>
  listMoveTasks(queue: string): Promise<MoveTask[]>
  startMoveTask(input: MoveTaskStartRequest): Promise<{ taskHandle: string }>
  cancelMoveTask(taskHandle: string): Promise<{ moved: number }>
  /** Milliseconds until this provider allows another purge of this queue. */
  purgeCooldownMs(queue: string): number
}

/** ListQueues pages and one GetQueueAttributes per queue, for each poll. */
export function estimateRequestsPerDay(queueCount: number, pollSeconds: number): number {
  return (Math.ceil(queueCount / 1000) + queueCount) * (86_400 / pollSeconds)
}

type Attributes = Record<string, string | undefined>
type Queue = RawQueue & { name: string; sqs: SqsQueueInfo; type: string; durable: true }
type QueueRecord = { row: Queue; targetArn?: string }
type MetricValues = { sent?: number; deleted?: number; age?: number }
type SqsMessage = {
  MessageId: string; ReceiptHandle: string; Body: string; Attributes?: Attributes
  MessageAttributes?: Record<string, { DataType?: string; StringValue?: string; BinaryValue?: string }>
}
type SqsMoveTask = {
  TaskHandle?: string; Status: MoveTask['status']; SourceArn: string; DestinationArn?: string
  MaxNumberOfMessagesPerSecond?: number; ApproximateNumberOfMessagesMoved?: number
  ApproximateNumberOfMessagesToMove?: number; StartedTimestamp: number; FailureReason?: string
}

const invalid = (message: string) => Object.assign(new Error(message), { code: 'invalid_params' as const })
const actionFailed = (message: string) => Object.assign(new Error(message), { code: 'action_failed' as const })
const nameFromArn = (arn: string) => arn.split(':').at(-1)!
const number = (value: string | undefined, fallback = 0) => value !== undefined && Number.isFinite(Number(value)) ? Number(value) : fallback
const period = 300
const purgeInterval = 60_000

function parseRedrivePolicy(value: string | undefined): { targetArn: string; maxReceiveCount: number } | undefined {
  if (!value) return
  // Refuse to treat an unreadable policy as a safe peek.
  let policy: { deadLetterTargetArn?: string; maxReceiveCount?: string | number } | null
  try { policy = JSON.parse(value) } catch { throw actionFailed('SQS returned an invalid RedrivePolicy.') }
  const count = Number(policy?.maxReceiveCount)
  if (!policy || typeof policy.deadLetterTargetArn !== 'string' || !policy.deadLetterTargetArn || !Number.isInteger(count) || count < 1)
    throw actionFailed('SQS returned an invalid RedrivePolicy.')
  return { targetArn: policy.deadLetterTargetArn, maxReceiveCount: count }
}

function guardFor(policy: ReturnType<typeof parseRedrivePolicy>): PeekGuard {
  return policy ? { blocked: true, maxReceiveCount: policy.maxReceiveCount, deadLetterQueue: nameFromArn(policy.targetArn) } : { blocked: false }
}

function queueRecord(region: string, name: string, url: string, attributes: Attributes): QueueRecord {
  const policy = parseRedrivePolicy(attributes.RedrivePolicy)
  const fifo = attributes.FifoQueue === 'true' || name.endsWith('.fifo')
  const sqs: SqsQueueInfo = {
    url, arn: attributes.QueueArn ?? '', fifo, visibilityTimeoutSeconds: number(attributes.VisibilityTimeout, 30),
    retentionSeconds: number(attributes.MessageRetentionPeriod, 345_600), delaySeconds: number(attributes.DelaySeconds)
  }
  const ready = number(attributes.ApproximateNumberOfMessages)
  const unacked = number(attributes.ApproximateNumberOfMessagesNotVisible)
  const row: Queue = {
    name, vhost: region, type: fifo ? 'FIFO' : 'Standard', durable: true, state: 'running', sqs,
    messages_ready: ready, messages_unacknowledged: unacked, messages_delayed: number(attributes.ApproximateNumberOfMessagesDelayed),
    messages: ready + unacked
  }
  if (policy) {
    sqs.deadLetterQueue = nameFromArn(policy.targetArn)
    sqs.maxReceiveCount = policy.maxReceiveCount
    row.arguments = { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': sqs.deadLetterQueue }
  }
  return { row, targetArn: policy?.targetArn }
}

async function mapQueues<T, U>(values: T[], run: (value: T) => Promise<U>): Promise<U[]> {
  const out: U[] = []
  let next = 0
  await Promise.all(Array.from({ length: Math.min(8, values.length) }, async () => {
    while (next < values.length) {
      const index = next++
      out[index] = await run(values[index])
    }
  }))
  return out
}

function messageBody(input: BrokerPublishInput): string {
  if (input.payloadEncoding !== 'base64') return input.payload
  try {
    const bytes = Uint8Array.from(atob(input.payload), char => char.charCodeAt(0))
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes)
  } catch {
    throw invalid('The base64 payload must encode valid UTF-8.')
  }
}

function peekMessage(message: SqsMessage, queue: string, remaining: number): PeekedMessage {
  const attributes = message.Attributes ?? {}
  const headers = Object.fromEntries(Object.entries(message.MessageAttributes ?? {}).map(([name, value]) => [name,
    value.DataType?.split('.')[0] === 'Number' ? Number(value.StringValue) : value.StringValue ?? value.BinaryValue
  ]))
  const sqs: SqsMessageInfo = {
    messageId: message.MessageId, receiveCount: number(attributes.ApproximateReceiveCount, 1),
    sentAt: attributes.SentTimestamp === undefined ? undefined : number(attributes.SentTimestamp),
    firstReceivedAt: attributes.ApproximateFirstReceiveTimestamp === undefined ? undefined : number(attributes.ApproximateFirstReceiveTimestamp),
    deadLetterSourceArn: attributes.DeadLetterQueueSourceArn, messageGroupId: attributes.MessageGroupId
  }
  return {
    payload: message.Body, payload_encoding: 'string', payload_bytes: utf8Bytes(message.Body),
    redelivered: sqs.receiveCount > 1, exchange: '', routing_key: queue, message_count: remaining,
    properties: { message_id: message.MessageId, headers, sqs }
  }
}

export function sqsProvider(cfg: SqsConnectionConfig, credentials: CredentialProvider, deps: { fetch?: FetchLike; now?: () => number } = {}): SqsProvider {
  const client = sqsClient(cfg, credentials, deps)
  const now = deps.now ?? Date.now
  const purges = new Map<string, number>()
  const purging = new Set<string>()
  const metrics = new Map<string, { expires: number; data: Promise<MetricValues> }>()
  let lastSources = new Map<string, string[]>()

  async function call<T>(action: string, body: Record<string, unknown>): Promise<T> {
    try { return await client.call<T>(action, body) }
    catch (error) {
      if (!(error instanceof SqsError)) throw error
      if (error.status === 400) {
        if (error.awsCode === 'AWS.SimpleQueueService.NonExistentQueue' || error.awsCode === 'QueueDoesNotExist')
          throw invalid('SQS queue not found.')
        throw invalid(error.message)
      }
      if (error.status === 403) throw Object.assign(new Error(error.message), { code: 'not_permitted' as const })
      throw actionFailed(error.message)
    }
  }

  async function queueUrl(name: string): Promise<string> {
    const { QueueUrl } = await call<{ QueueUrl?: string }>('GetQueueUrl', { QueueName: name })
    if (!QueueUrl) throw actionFailed('SQS did not return a queue URL.')
    return QueueUrl
  }

  async function getAttributes(url: string, names = ['All']): Promise<Attributes> {
    const { Attributes } = await call<{ Attributes?: Attributes }>('GetQueueAttributes', { QueueUrl: url, AttributeNames: names })
    return Attributes ?? {}
  }

  async function queueArn(name: string): Promise<string> {
    const { QueueArn } = await getAttributes(await queueUrl(name), ['QueueArn'])
    if (!QueueArn) throw actionFailed('SQS did not return a queue ARN.')
    return QueueArn
  }

  async function listQueues(): Promise<Queue[]> {
    const urls: string[] = []
    let token: string | undefined
    do {
      const page: { QueueUrls?: string[]; NextToken?: string } = await call('ListQueues', {
        MaxResults: 1000, QueueNamePrefix: cfg.queuePrefix || undefined, NextToken: token
      })
      urls.push(...(page.QueueUrls ?? []))
      token = page.NextToken
    } while (token)

    const records = await mapQueues(urls, async url => queueRecord(cfg.region, url.split('/').at(-1)!, url, await getAttributes(url)))
    const sources = new Map<string, string[]>()
    for (const { row, targetArn } of records) {
      if (!targetArn) continue
      const names = sources.get(targetArn) ?? []
      names.push(row.name)
      sources.set(targetArn, names)
    }
    lastSources = sources
    return records.map(({ row }) => {
      row.sqs.sourceQueues = sources.get(row.sqs.arn) ?? []
      return row
    })
  }

  async function loadMetrics(queue: string, at: number): Promise<MetricValues> {
    const end = Math.floor(at / 1000 / period) * period
    const descriptions = [
      ['sent', 'NumberOfMessagesSent', 'Sum'], ['deleted', 'NumberOfMessagesDeleted', 'Sum'], ['age', 'ApproximateAgeOfOldestMessage', 'Maximum']
    ] as const
    const { MetricDataResults } = await client.cloudwatch<{ MetricDataResults?: { Id: keyof MetricValues; Values?: number[] }[] }>('GetMetricData', {
      StartTime: end - period, EndTime: end,
      MetricDataQueries: descriptions.map(([Id, MetricName, Stat]) => ({ Id, MetricStat: {
        Metric: { Namespace: 'AWS/SQS', MetricName, Dimensions: [{ Name: 'QueueName', Value: queue }] }, Period: period, Stat
      } }))
    })
    const values: MetricValues = {}
    for (const id of ['sent', 'deleted', 'age'] as const) {
      const value = MetricDataResults?.find(result => result.Id === id)?.Values?.[0]
      if (value !== undefined && Number.isFinite(value)) values[id] = value
    }
    return values
  }

  async function addMetrics(row: Queue): Promise<void> {
    if (!cfg.cloudwatchRates) return
    const at = now(), key = row.sqs.arn || row.sqs.url
    let cached = metrics.get(key)
    if (!cached || cached.expires <= at) {
      // CloudWatch permission or availability need not prevent SQS queue polling.
      cached = { expires: at + period * 1000, data: loadMetrics(row.name, at).catch(() => ({})) }
      metrics.set(key, cached)
    }
    const { sent, deleted, age } = await cached.data
    row.message_stats = {
      ...(sent === undefined ? {} : { publish_details: { rate: sent / period } }),
      ...(deleted === undefined ? {} : { deliver_get_details: { rate: deleted / period } })
    }
    row.sqs.oldestAgeSeconds = age
  }

  function purgeCooldownMs(queue: string): number {
    const until = purges.get(queue)
    if (until !== undefined && until > now()) return until - now()
    purges.delete(queue)
    return 0
  }

  async function startMoveTask(input: MoveTaskStartRequest): Promise<{ taskHandle: string }> {
    const { source, destination, maxPerSecond } = input
    if (source === destination) throw invalid('Source and target are the same queue.')
    const [SourceArn, DestinationArn] = await Promise.all([queueArn(source), destination ? queueArn(destination) : undefined])
    const { TaskHandle } = await call<{ TaskHandle?: string }>('StartMessageMoveTask', {
      SourceArn, DestinationArn, MaxNumberOfMessagesPerSecond: maxPerSecond
    })
    if (!TaskHandle) throw actionFailed('SQS did not return a move task handle.')
    return { taskHandle: TaskHandle }
  }

  return {
    kind: 'sqs', capabilities: { ...SQS_CAPABILITIES, cloudwatchRates: cfg.cloudwatchRates },
    async fetchRaw() {
      const queues = await listQueues()
      await mapQueues(queues, addMetrics)
      return { overview: {}, queues, nodes: [] }
    },
    async queueDetail(_vhost, name) {
      const url = await queueUrl(name)
      const { row } = queueRecord(cfg.region, name, url, await getAttributes(url))
      row.sqs.sourceQueues = lastSources.get(row.sqs.arn)
      await addMetrics(row)
      return { ...queueDetail(row, []), sourceTypes: {}, sqs: row.sqs }
    },
    async publish(input) {
      if (input.exchange) throw invalid('SQS does not support exchanges.')
      if (!input.routingKey) throw invalid('Give a routing key (the queue name).')
      const { messageGroupId, deduplicationId, delaySeconds } = input.sqs ?? {}
      if (input.routingKey.endsWith('.fifo') && !messageGroupId?.trim()) throw invalid('FIFO queues require a message group ID.')
      const body = messageBody(input)
      const headers = Object.entries(input.headers ?? {})
      const MessageAttributes = headers.length ? Object.fromEntries(headers.map(([name, value]) => [name, {
        DataType: typeof value === 'number' ? 'Number' : 'String', StringValue: String(value)
      }])) : undefined
      await call('SendMessage', { QueueUrl: await queueUrl(input.routingKey), MessageBody: body, MessageAttributes,
        MessageGroupId: messageGroupId, MessageDeduplicationId: deduplicationId, DelaySeconds: delaySeconds })
      return { routed: true }
    },
    async peekGuard(queue) {
      const attributes = await getAttributes(await queueUrl(queue), ['RedrivePolicy'])
      return guardFor(parseRedrivePolicy(attributes.RedrivePolicy))
    },
    async getMessages(_vhost, queue, count, requeue, opts) {
      const QueueUrl = await queueUrl(queue)
      const attributes = await getAttributes(QueueUrl, ['RedrivePolicy', 'VisibilityTimeout', 'ApproximateNumberOfMessages'])
      const guard = guardFor(parseRedrivePolicy(attributes.RedrivePolicy))
      if (requeue && guard.blocked && !opts?.force)
        throw invalid(`Peeking ${queue} counts as a receive: after ${guard.maxReceiveCount} receives SQS moves messages to ${guard.deadLetterQueue}. Confirm to peek anyway.`)

      const approx = number(attributes.ApproximateNumberOfMessages)
      const out: PeekedMessage[] = []
      const seen = new Set<string>()
      while (out.length < count) {
        const { Messages = [] } = await call<{ Messages?: SqsMessage[] }>('ReceiveMessage', {
          QueueUrl, MaxNumberOfMessages: Math.min(10, count - out.length),
          VisibilityTimeout: requeue ? 0 : number(attributes.VisibilityTimeout, 30),
          MessageSystemAttributeNames: ['All'], MessageAttributeNames: ['All']
        })
        const batch = requeue ? Messages.filter(message => !seen.has(message.MessageId)) : Messages
        if (!batch.length) break
        if (!requeue) {
          const { Failed } = await call<{ Failed?: unknown[] }>('DeleteMessageBatch', {
            QueueUrl, Entries: batch.map((message, i) => ({ Id: String(i), ReceiptHandle: message.ReceiptHandle }))
          })
          if (Failed?.length) throw actionFailed(`SQS failed to delete ${Failed.length} of ${batch.length} messages in a batch.`)
        }
        for (const message of batch) {
          seen.add(message.MessageId)
          out.push(peekMessage(message, queue, Math.max(0, approx - out.length - 1)))
        }
      }
      return out
    },
    purgeCooldownMs,
    async purgeQueue(_vhost, queue) {
      const remaining = purging.has(queue) ? purgeInterval : purgeCooldownMs(queue)
      if (remaining > 0) throw invalid(`Purge is allowed once every 60 s; try again in ${Math.ceil(remaining / 1000)} s.`)
      purging.add(queue)
      try {
        await call('PurgeQueue', { QueueUrl: await queueUrl(queue) })
        purges.set(queue, now() + purgeInterval)
      } finally { purging.delete(queue) }
    },
    async deleteQueue(_vhost, queue, opts) {
      const QueueUrl = await queueUrl(queue)
      if (opts.ifEmpty) {
        const attributes = await getAttributes(QueueUrl, ['ApproximateNumberOfMessages'])
        if (number(attributes.ApproximateNumberOfMessages) > 0) throw invalid(`Queue ${queue} is not empty.`)
      }
      await call('DeleteQueue', { QueueUrl })
    },
    async declareQueue(_vhost: string, name: string, opts: QueueOptions) {
      const args = opts.arguments
      const attributes: Record<string, string> = {}
      const numeric = { visibilityTimeout: 'VisibilityTimeout', retentionSeconds: 'MessageRetentionPeriod', delaySeconds: 'DelaySeconds' } as const
      for (const [key, value] of Object.entries(args)) {
        if (Object.hasOwn(numeric, key)) {
          if (typeof value !== 'number' || !Number.isInteger(value) || value < 0) throw invalid(`${key} must be a non-negative integer.`)
          attributes[numeric[key as keyof typeof numeric]] = String(value)
        } else if (key !== 'fifo' && key !== 'deadLetterQueue' && key !== 'maxReceiveCount') {
          throw invalid(`Unsupported SQS queue argument: ${key}.`)
        }
      }
      const fifo = name.endsWith('.fifo')
      if (args.fifo !== undefined && (typeof args.fifo !== 'boolean' || args.fifo !== fifo))
        throw invalid('FIFO queue names must end in .fifo and Standard queue names must not.')
      if (fifo) attributes.FifoQueue = 'true'
      const { deadLetterQueue, maxReceiveCount } = args
      if (deadLetterQueue !== undefined || maxReceiveCount !== undefined) {
        if (typeof deadLetterQueue !== 'string' || !deadLetterQueue.trim() || typeof maxReceiveCount !== 'number' ||
            !Number.isInteger(maxReceiveCount) || maxReceiveCount < 1)
          throw invalid('Give a dead-letter queue name and a positive integer maxReceiveCount.')
        attributes.RedrivePolicy = JSON.stringify({ deadLetterTargetArn: await queueArn(deadLetterQueue), maxReceiveCount })
      }
      await call('CreateQueue', { QueueName: name, Attributes: attributes })
    },
    async redriveTargets(queue) {
      const queues = await listQueues()
      const suggested = queues.find(row => row.name === queue)?.sqs.sourceQueues?.[0] ?? null
      return { queues: queues.map(row => row.name).filter(name => name !== queue).sort(), suggested,
        reason: suggested === null ? null : 'dead-letter-routing-key', shovel: false }
    },
    async redrive({ from, to, maxPerSecond }) {
      const { taskHandle } = await startMoveTask({ source: from, destination: to, maxPerSecond })
      return { method: 'move-task', moved: 0, failed: 0, returned: 0, taskHandle }
    },
    async listMoveTasks(queue) {
      const { Results = [] } = await call<{ Results?: SqsMoveTask[] }>('ListMessageMoveTasks', {
        SourceArn: await queueArn(queue), MaxResults: 10
      })
      return Results.map(task => ({
        taskHandle: task.TaskHandle, status: task.Status, sourceQueue: nameFromArn(task.SourceArn),
        destinationQueue: task.DestinationArn ? nameFromArn(task.DestinationArn) : undefined,
        maxPerSecond: task.MaxNumberOfMessagesPerSecond, moved: task.ApproximateNumberOfMessagesMoved ?? 0,
        toMove: task.ApproximateNumberOfMessagesToMove, startedAt: task.StartedTimestamp, failureReason: task.FailureReason
      })).sort((a, b) => b.startedAt - a.startedAt)
    },
    startMoveTask,
    async cancelMoveTask(taskHandle) {
      const { ApproximateNumberOfMessagesMoved } = await call<{ ApproximateNumberOfMessagesMoved?: number }>('CancelMessageMoveTask', { TaskHandle: taskHandle })
      return { moved: ApproximateNumberOfMessagesMoved ?? 0 }
    }
  }
}
