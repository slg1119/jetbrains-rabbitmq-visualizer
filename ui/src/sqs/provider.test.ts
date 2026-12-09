import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, summarize } from '../model'
import type { FetchLike } from './client'
import { estimateRequestsPerDay, sqsProvider } from './provider'

const region = 'us-east-1'
const endpoint = 'http://localhost:29324/'
const url = (name: string) => `${endpoint}123456789012/${name}`
const arn = (name: string) => `arn:aws:sqs:${region}:123456789012:${name}`
const policy = { deadLetterTargetArn: arn('orders-dlq'), maxReceiveCount: '3' }
const attributes = (name: string) => ({
  QueueArn: arn(name), VisibilityTimeout: '45', MessageRetentionPeriod: '3600', DelaySeconds: '5',
  ApproximateNumberOfMessages: '20', ApproximateNumberOfMessagesNotVisible: '2', ApproximateNumberOfMessagesDelayed: '5',
  ...(name === 'orders' ? { RedrivePolicy: JSON.stringify(policy) } : {}),
  ...(name.endsWith('.fifo') ? { FifoQueue: 'true' } : {})
})
type Body = Record<string, unknown>
type Script = Record<string, (body: Body) => unknown>
const invalidParams = (message?: string) => (error: unknown) => error instanceof Error &&
  (error as Error & { code?: string }).code === 'invalid_params' && (message === undefined || error.message === message)

function setup(script: Script = {}, cloudwatchRates = false) {
  const calls: { action: string; body: Body }[] = []
  const base: Script = {
    ListQueues: () => ({ QueueUrls: ['orders', 'orders-dlq', 'payments.fifo'].map(url) }),
    GetQueueUrl: body => ({ QueueUrl: url(String(body.QueueName)) }),
    GetQueueAttributes: body => ({ Attributes: attributes(String(body.QueueUrl).split('/').at(-1)!) })
  }
  const fetch: FetchLike = async (_url, init) => {
    const action = init.headers['x-amz-target'].split('.').at(-1)!
    const body = JSON.parse(init.body!) as Body
    calls.push({ action, body })
    const reply = script[action] ?? base[action]
    if (!reply) throw new Error(`Unexpected call ${action}`)
    const response = await reply(body)
    return { status: 200, text: async () => JSON.stringify(response) }
  }
  let time = Date.parse('2026-12-09T01:05:00Z')
  const credentials = { get: async () => ({ accessKeyId: 'FAKE-KEY-ID', secretAccessKey: 'fictional-secret' }), region: async () => region }
  const provider = sqsProvider({ region, endpoint, cloudwatchRates, queuePrefix: 'order' }, credentials, { fetch, now: () => time })
  return { provider, calls, bodies: (action: string) => calls.filter(c => c.action === action).map(c => c.body),
    advance: (ms: number) => { time += ms } }
}

test('maps SQS queues, dead-letter links and delayed counts into the snapshot', async () => {
  const { provider, bodies } = setup()
  const raw = await provider.fetchRaw()
  assert.deepEqual(bodies('ListQueues'), [{ QueueNamePrefix: 'order', MaxResults: 1000 }])
  assert.equal(raw.queues.length, 3)
  assert.equal(raw.queues[0].messages, 22)
  assert.equal(raw.queues[0].consumers, undefined)
  assert.equal(raw.queues[0].sqs?.deadLetterQueue, 'orders-dlq')
  assert.deepEqual(raw.queues[1].sqs?.sourceQueues, ['orders'])
  assert.equal(raw.queues[2].sqs?.fifo, true)
  const snapshot = summarize(raw, { ...DEFAULT_CONFIG, dlqPattern: '' }, [], 0)
  assert.equal(snapshot.queues.find(q => q.name === 'orders-dlq')?.isDlq, true)
  assert.deepEqual(snapshot.stalled, { queues: 0, messages: 0 })
  assert.equal(snapshot.queues.find(q => q.name === 'orders')?.delayed, 5)
  assert.equal(snapshot.queues[0].vhost, region)
})

test('follows ListQueues NextToken', async () => {
  const { provider, bodies } = setup({ ListQueues: body => body.NextToken
    ? { QueueUrls: [url('orders-dlq')] } : { QueueUrls: [url('orders')], NextToken: 'page-2' } })
  assert.equal((await provider.fetchRaw()).queues.length, 2)
  assert.deepEqual(bodies('ListQueues').map(body => body.NextToken), [undefined, 'page-2'])
})

test('guards a requeue peek with a RedrivePolicy and uses zero visibility after confirmation', async () => {
  const { provider, bodies } = setup({ ReceiveMessage: () => ({ Messages: [{
    MessageId: 'message-1', Body: '주문', Attributes: { ApproximateReceiveCount: '2', SentTimestamp: '1000' },
    MessageAttributes: { tries: { DataType: 'Number', StringValue: '2' } }
  }] }) })
  assert.deepEqual(await provider.peekGuard('orders'), { blocked: true, maxReceiveCount: 3, deadLetterQueue: 'orders-dlq' })
  await assert.rejects(provider.getMessages(region, 'orders', 1, true), invalidParams(
    'Peeking orders counts as a receive: after 3 receives SQS moves messages to orders-dlq. Confirm to peek anyway.'))
  assert.equal(bodies('ReceiveMessage').length, 0)
  const [message] = await provider.getMessages(region, 'orders', 1, true, { force: true })
  assert.equal(bodies('ReceiveMessage')[0].VisibilityTimeout, 0)
  assert.deepEqual(bodies('ReceiveMessage')[0].MessageSystemAttributeNames, ['All'])
  assert.equal(message.payload_bytes, 6)
  assert.equal(message.redelivered, true)
  assert.deepEqual(message.properties.headers, { tries: 2 })
})

test('ack mode receives in batches of ten and deletes the received messages', async () => {
  const { provider, bodies } = setup({
    ReceiveMessage: body => ({ Messages: Array.from({ length: Number(body.MaxNumberOfMessages) }, (_, i) => ({
      MessageId: `message-${i}`, ReceiptHandle: `receipt-${i}`, Body: 'example'
    })) }),
    DeleteMessageBatch: () => ({})
  })
  assert.equal((await provider.getMessages(region, 'orders', 11, false)).length, 11)
  assert.deepEqual(bodies('ReceiveMessage').map(body => body.MaxNumberOfMessages), [10, 1])
  assert.equal(bodies('ReceiveMessage')[0].VisibilityTimeout, 45)
  const entries = bodies('DeleteMessageBatch')[0].Entries as Body[]
  assert.equal(entries.length, 10)
  assert.equal(entries[0].ReceiptHandle, 'receipt-0')
})

test('FIFO publish requires a group and maps options, base64 and message attributes', async () => {
  const { provider, bodies } = setup({ SendMessage: () => ({}) })
  const input = { vhost: region, routingKey: 'payments.fifo', payload: '7KO866y4', payloadEncoding: 'base64' as const,
    headers: { trace: 'example', attempts: 2, paid: true } }
  await assert.rejects(provider.publish(input), invalidParams())
  await assert.rejects(provider.publish({ ...input, payload: '/w==', sqs: { messageGroupId: 'payments' } }), invalidParams())
  assert.deepEqual(await provider.publish({ ...input, sqs: { messageGroupId: 'payments', deduplicationId: 'payment-1' } }), { routed: true })
  assert.deepEqual(bodies('SendMessage'), [{ QueueUrl: url('payments.fifo'), MessageBody: '주문', MessageGroupId: 'payments',
    MessageDeduplicationId: 'payment-1', MessageAttributes: {
      trace: { DataType: 'String', StringValue: 'example' }, attempts: { DataType: 'Number', StringValue: '2' },
      paid: { DataType: 'String', StringValue: 'true' }
    } }])
})

test('purge starts a per-queue 60-second cooldown', async () => {
  const { provider, advance, bodies } = setup({ PurgeQueue: () => ({}) })
  await provider.purgeQueue(region, 'orders')
  assert.equal(provider.purgeCooldownMs('orders'), 60_000)
  assert.equal(provider.purgeCooldownMs('orders-dlq'), 0)
  await assert.rejects(provider.purgeQueue(region, 'orders'), invalidParams('Purge is allowed once every 60 s; try again in 60 s.'))
  assert.equal(bodies('PurgeQueue').length, 1)
  advance(60_000)
  assert.equal(provider.purgeCooldownMs('orders'), 0)
  await provider.purgeQueue(region, 'orders')
})

test('declareQueue resolves the DLQ ARN and builds a RedrivePolicy', async () => {
  const { provider, bodies } = setup({ CreateQueue: () => ({}) })
  await provider.declareQueue(region, 'orders', { durable: true, auto_delete: false, arguments: {
    visibilityTimeout: 45, retentionSeconds: 3600, delaySeconds: 5, deadLetterQueue: 'orders-dlq', maxReceiveCount: 3
  } })
  assert.deepEqual(bodies('GetQueueAttributes'), [{ QueueUrl: url('orders-dlq'), AttributeNames: ['QueueArn'] }])
  assert.deepEqual(bodies('CreateQueue'), [{ QueueName: 'orders', Attributes: {
    VisibilityTimeout: '45', MessageRetentionPeriod: '3600', DelaySeconds: '5',
    RedrivePolicy: JSON.stringify({ deadLetterTargetArn: arn('orders-dlq'), maxReceiveCount: 3 })
  } }])
})

test('redrive starts a move task and returns its handle', async () => {
  const { provider, bodies } = setup({ StartMessageMoveTask: () => ({ TaskHandle: 'task-1' }) })
  assert.deepEqual(await provider.redrive({ from: 'orders-dlq', to: 'orders', maxPerSecond: 25 }), {
    method: 'move-task', moved: 0, failed: 0, returned: 0, taskHandle: 'task-1'
  })
  assert.deepEqual(bodies('StartMessageMoveTask'), [{ SourceArn: arn('orders-dlq'), DestinationArn: arn('orders'), MaxNumberOfMessagesPerSecond: 25 }])
})

test('CloudWatch rates and age are cached for five minutes', async () => {
  const { provider, advance, bodies } = setup({ GetMetricData: body => ({
    MetricDataResults: (body.MetricDataQueries as { Id: string; MetricStat: { Metric: { MetricName: string } } }[])
      .map(query => ({ Id: query.Id, Values: [{ NumberOfMessagesSent: 600, NumberOfMessagesDeleted: 300,
        ApproximateAgeOfOldestMessage: 90 }[query.MetricStat.Metric.MetricName]] }))
  }) }, true)
  const [orders] = (await provider.fetchRaw()).queues
  assert.equal(orders.message_stats?.publish_details?.rate, 2)
  assert.equal(orders.message_stats?.deliver_get_details?.rate, 1)
  assert.equal(orders.sqs?.oldestAgeSeconds, 90)
  const initial = bodies('GetMetricData').length
  advance(299_999)
  await provider.fetchRaw()
  assert.equal(bodies('GetMetricData').length, initial)
  advance(1)
  await provider.fetchRaw()
  assert.equal(bodies('GetMetricData').length, initial * 2)
})

test('estimates requests including each ListQueues page', () => {
  assert.equal(estimateRequestsPerDay(100, 30), 290880)
})
