import { assert, test } from 'orca/testing'
import { sqsClient, SqsError } from './client'
import { signRequest } from './sigv4'

const region = 'us-east-1'
const now = () => Date.parse('2026-12-09T01:02:03Z')
const keys = { accessKeyId: 'FAKE-KEY-ID', secretAccessKey: 'fictional-secret', sessionToken: 'fictional-token' }
const credentials = { get: async () => keys, region: async () => region }

test('SQS sends signed JSON to the regional endpoint', async () => {
  const client = sqsClient({ region }, credentials, { now, fetch: async (url, init) => {
    assert.equal(url, 'https://sqs.us-east-1.amazonaws.com/')
    assert.equal(init.method, 'POST')
    assert.equal(init.body, '{"QueueNamePrefix":"orders"}')
    const headers = { 'x-amz-target': 'AmazonSQS.ListQueues', 'content-type': 'application/x-amz-json-1.0' }
    assert.equal(init.headers['x-amz-target'], headers['x-amz-target'])
    assert.equal(init.headers['content-type'], headers['content-type'])
    assert.equal(init.headers.authorization, signRequest({
      url, method: 'POST', body: init.body!, headers, credentials: keys, region, service: 'sqs', now: new Date(now())
    }).authorization)
    return { status: 200, text: async () => '{"QueueUrls":[]}' }
  } })
  assert.deepEqual(await client.call('ListQueues', { QueueNamePrefix: 'orders' }), { QueueUrls: [] })
})

test('SQS uses the custom endpoint and CloudWatch uses its own regional target', async () => {
  const calls: unknown[] = []
  const client = sqsClient({ region, endpoint: 'http://localhost:29324/sqs' }, credentials, { now, fetch: async (url, init) => {
    const service = init.headers.authorization.includes('/monitoring/') ? 'monitoring' : 'sqs'
    calls.push([url, init.headers['x-amz-target'], service])
    return { status: 200, text: async () => '' }
  } })
  await client.call('ListQueues', {})
  await client.cloudwatch('GetMetricData', {})
  assert.deepEqual(calls, [
    ['http://localhost:29324/sqs', 'AmazonSQS.ListQueues', 'sqs'],
    ['https://monitoring.us-east-1.amazonaws.com/', 'GraniteServiceVersion20100801.GetMetricData', 'monitoring']
  ])
})

test('SQS normalizes AWS error codes and omits response text containing credentials', async () => {
  const client = sqsClient({ region }, credentials, { now, fetch: async () => ({
    status: 400, text: async () => JSON.stringify({
      __type: 'com.amazonaws.sqs#QueueDoesNotExist', message: `${keys.secretAccessKey} ${keys.sessionToken}`
    })
  }) })
  await assert.rejects(client.call('GetQueueUrl', {}), (error: unknown) => {
    return error instanceof SqsError && error.status === 400 && error.awsCode === 'QueueDoesNotExist' &&
      !error.message.includes(keys.secretAccessKey) && !error.message.includes(keys.sessionToken)
  })
})
