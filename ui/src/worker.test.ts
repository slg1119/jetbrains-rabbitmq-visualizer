import { assert, mockHost, mountWorker, test } from 'orca/testing'
import * as main from './worker'
import { SQS_CAPABILITIES } from './broker/provider'
import type { SqsProvider } from './sqs/provider'
import type { AwsEnv } from './sqs/credentials'
import type { MfaRequired } from './protocol-sqs'

function mountSqs(overrides: Partial<SqsProvider> = {}, readOnly = false) {
  const unexpected = async () => { throw new Error('Unexpected SQS provider call') }
  const provider: SqsProvider = {
    kind: 'sqs', capabilities: SQS_CAPABILITIES,
    fetchRaw: async () => ({ overview: {}, nodes: [], queues: [] }),
    queueDetail: unexpected, publish: unexpected, getMessages: unexpected,
    purgeQueue: unexpected, deleteQueue: unexpected, declareQueue: unexpected,
    peekGuard: unexpected, redriveTargets: unexpected, redrive: unexpected,
    listMoveTasks: unexpected, startMoveTask: unexpected, cancelMoveTask: unexpected, purgeCooldownMs: () => 0,
    ...overrides
  }
  return mountWorker({ ...main, default: orca => main.default(orca, () => provider) }, { host: mockHost({ settings: { readOnly } }) })
}

test('rmq.peek passes force to an SQS provider', async () => {
  const calls: unknown[] = []
  const worker = await mountSqs({ getMessages: async (...args) => { calls.push(args); return [] } })
  try {
    await worker.request('rmq.peek', { vhost: 'us-east-1', queue: 'orders', count: 8, requeue: true, force: true })
    assert.deepEqual(calls, [['us-east-1', 'orders', 8, true, { force: true }]])
  } finally { await worker.deactivate() }
})

test('rmq.moveTask.start is refused in read-only mode before calling the provider', async () => {
  const worker = await mountSqs({ peekGuard: async () => ({ blocked: true }), listMoveTasks: async () => [] }, true)
  try {
    const error = await rejection(worker.request('rmq.moveTask.start', { source: 'orders-dlq' }))
    assert.equal(error.code, 'not_permitted')
    assert.equal((await rejection(worker.request('rmq.moveTask.cancel', { taskHandle: 'task-1' }))).code, 'not_permitted')
    assert.deepEqual(await worker.request('rmq.peekGuard', { vhost: 'us-east-1', queue: 'orders' }), { blocked: true })
    assert.deepEqual(await worker.request('rmq.moveTasks', { queue: 'orders-dlq' }), { tasks: [] })
  } finally { await worker.deactivate() }
})

test('rmq.redrive calls the SQS provider with the selected destination and rate', async () => {
  const calls: unknown[] = []
  const answer = { method: 'move-task' as const, moved: 0, failed: 0, returned: 0, taskHandle: 'task-1' }
  const worker = await mountSqs({ redrive: async input => { calls.push(input); return answer } })
  try {
    const input = { vhost: 'us-east-1', from: 'orders-dlq', to: 'orders', count: 'all' as const, stripXDeath: false, maxPerSecond: 25 }
    assert.deepEqual(await worker.request('rmq.redrive', input), answer)
    assert.deepEqual(await worker.request('rmq.redrive', { ...input, to: '' }), answer)
    assert.deepEqual(calls, [{ from: 'orders-dlq', to: 'orders', maxPerSecond: 25 }, { from: 'orders-dlq', to: undefined, maxPerSecond: 25 }])
  } finally { await worker.deactivate() }
})

test('rmq.moveMessages refuses SQS profiles', async () => {
  const worker = await mountSqs()
  try {
    const error = await rejection(worker.request('rmq.moveMessages', { vhost: 'us-east-1', source: 'orders', destination: 'orders-dlq' }))
    assert.equal(error.code, 'invalid_params')
    assert.equal(error.message, 'Moving messages is not available for SQS profiles.')
  } finally { await worker.deactivate() }
})

test('SQS publish and replay pass FIFO options through to the provider', async () => {
  const options: unknown[] = []
  const worker = await mountSqs({ publish: async input => { options.push(input.sqs); return { routed: true } } })
  try {
    const dest = { vhost: 'us-east-1', exchange: '', routingKey: 'payments.fifo' }
    const sqs = { messageGroupId: 'payments', deduplicationId: 'payment-1' }
    const result = { sent: 1, routed: 1, unrouted: 0 }
    assert.deepEqual(await worker.request('rmq.publish', { ...dest, payload: 'order', sqs }), result)
    assert.deepEqual(await worker.request('rmq.replay', { ...dest, messages: [{
      payload: 'order', payloadEncoding: 'string', properties: { sqs: { messageGroupId: 'payments' } }
    }] }), result)
    assert.deepEqual(options, [sqs, { messageGroupId: 'payments', deduplicationId: 'messages.json-0' }])
  } finally { await worker.deactivate() }
})

test('FIFO replay preserves explicit options and generates one deduplication ID per file message', async () => {
  const options: unknown[] = []
  const worker = await mountSqs({ publish: async input => { options.push(input.sqs); return { routed: true } } })
  try {
    const dest = { vhost: 'us-east-1', exchange: '', routingKey: 'payments.fifo', ratePerSecond: 500 }
    const message = { payload: 'order', payloadEncoding: 'string' as const, properties: { sqs: { messageGroupId: 'archived' } } }
    const request = { ...dest, fileName: 'orders.json', messages: [message, message], sqs: { messageGroupId: 'payments' } }
    assert.deepEqual(await worker.request('rmq.replay', request), { sent: 2, routed: 2, unrouted: 0 })
    assert.deepEqual(options.splice(0), [
      { messageGroupId: 'payments', deduplicationId: 'orders.json-0' },
      { messageGroupId: 'payments', deduplicationId: 'orders.json-1' },
    ])
    const explicit = { messageGroupId: 'express', deduplicationId: 'keep-me', delaySeconds: 0 }
    await worker.request('rmq.replay', { ...request, messages: [message], sqs: explicit })
    assert.deepEqual(options.splice(0), [explicit])

    await worker.request('rmq.replay', { ...request, fileName: '주문 export.json', messages: [message] })
    const generated = options[0] as { deduplicationId: string }
    assert.match(generated.deduplicationId, /^[a-f0-9]{64}-0$/)
  } finally { await worker.deactivate() }
})

test('SQS purge reports its cooldown and search fetch uses requeue without force', async () => {
  const calls: unknown[] = []
  const worker = await mountSqs({
    purgeQueue: async (...args) => { calls.push(args) }, purgeCooldownMs: () => 60_000,
    getMessages: async (...args) => { calls.push(args); return [] }
  })
  try {
    const queue = { vhost: 'us-east-1', queue: 'orders' }
    assert.deepEqual(await worker.request('rmq.purge', queue), { ok: true, cooldownMs: 60_000 })
    assert.deepEqual(await worker.request('rmq.searchFetch', { ...queue, count: 20 }), { messages: [], remaining: 0 })
    assert.deepEqual(calls, [['us-east-1', 'orders'], ['us-east-1', 'orders', 20, true]])
  } finally { await worker.deactivate() }
})

test('refresh posts metrics and skips identical status updates', async () => {
  const original = globalThis.fetch
  globalThis.fetch = async input => new Response(JSON.stringify(String(input).includes('/api/overview') ? {} : String(input).includes('/api/queues') ? [{name:'jobs',messages:20,messages_ready:20}] : []))
  const host = mockHost()
  const worker = await mountWorker(main,{host})
  try {
    await worker.request('rmq.refresh')
    assert.equal(host.callsOf('statusBar.update').length,1)
    const update = host.callsOf('statusBar.update')[0] as {text:string,tone:string}
    assert.equal(update.text,'20 msgs')
    assert.equal(update.tone,'success')
    assert.equal(worker.posts[0].event,'rmq.updated')
    await worker.request('rmq.refresh')
    assert.equal(host.callsOf('statusBar.update').length,1)
    assert.deepEqual(worker.refusals,[])
  } finally { await worker.deactivate(); globalThis.fetch = original }
})
test('401 produces danger status', async () => {
  const original = globalThis.fetch
  globalThis.fetch = async () => new Response('',{status:401})
  const host = mockHost()
  const worker = await mountWorker(main,{host})
  try {
    const answer = await worker.request('rmq.refresh')
    assert.equal(answer.status,'error')
    const update = host.callsOf('statusBar.update')[0] as {text:string,tone:string}
    assert.equal(update.text,'RabbitMQ down')
    assert.equal(update.tone,'danger')
    assert.deepEqual(worker.refusals,[])
  } finally { await worker.deactivate(); globalThis.fetch = original }
})

test('monitoring list and detail requests use GET and normalize the result', async ()=>{
  const original=globalThis.fetch
  const calls:string[]=[]
  globalThis.fetch=async (input,init)=>{
    const url=String(input)
    calls.push((init?.method ?? 'GET')+' '+url)
    const data=url.includes('/bindings')?[{source:'events',destination:'jobs',routing_key:'jobs',properties_key:'jobs~key'}]:
      url.includes('/api/queues/%2F/jobs')?{name:'jobs',vhost:'/',messages:3,consumer_details:[{consumer_tag:'tag'}]}:
      url.includes('/api/exchanges/%2F/events')?{name:'events',vhost:'/',type:'topic'}:
      url.includes('/api/exchanges')?[{name:'events',vhost:'/',type:'topic'}]:
      url.includes('/api/connections')?[{name:'local',peer_host:'localhost',peer_port:5672}]:
      url.includes('/api/overview')?{}:[]
    return new Response(JSON.stringify(data))
  }
  const worker=await mountWorker(main)
  try {
    const list=await worker.request('rmq.list',{kind:'connections'})
    assert.equal(list.kind,'connections')
    if(list.kind==='connections') assert.equal(list.rows[0].peer,'localhost:5672')
    const queue=await worker.request('rmq.queue',{vhost:'/',name:'jobs'})
    assert.equal(queue.messages,3)
    assert.equal(queue.consumerList[0].tag,'tag')
    assert.equal(queue.bindings[0].routingKey,'jobs')
    assert.equal(queue.bindings[0].propertiesKey,'jobs~key')
    assert.equal(queue.sourceTypes?.events,'topic')
    const exchange=await worker.request('rmq.exchange',{vhost:'/',name:'events'})
    assert.equal(exchange.type,'topic')
    assert.equal(exchange.bindings.length,1)
    assert.equal(exchange.bindings[0].propertiesKey,'jobs~key')
    assert.equal(calls.every(call=>call.startsWith('GET ')),true)
  } finally {await worker.deactivate();globalThis.fetch=original}
})

type Call = { method: string; url: string; body: Record<string, unknown> | undefined; accept: string }
/** Stubs fetch for one test: `answer` maps each call to a JSON body (or a Response). */
function stubFetch(answer: (call: Call) => unknown = () => null) {
  const original = globalThis.fetch
  const calls: Call[] = []
  globalThis.fetch = async (input, init) => {
    const call = { method: init?.method ?? 'GET', url: String(input), body: typeof init?.body === 'string' ? JSON.parse(init.body) : undefined, accept: String((init?.headers as Record<string, string> | undefined)?.accept ?? '') }
    if (!call.url.includes('/api/overview') && !call.url.includes('/api/nodes') && !(call.method === 'GET' && /\/api\/queues(\?|$)/.test(call.url))) calls.push(call)
    const out = call.url.includes('/api/overview') ? {} : call.method === 'GET' && /\/api\/(queues|nodes)(\?|$)/.test(call.url) ? [] : answer(call)
    return out instanceof Response ? out : new Response(out === null ? '' : JSON.stringify(out))
  }
  return { calls, restore: () => { globalThis.fetch = original } }
}
async function rejection(promise: Promise<unknown>): Promise<{ code?: string; message: string }> {
  try { await promise } catch (error) { return error as { code?: string; message: string } }
  throw new Error('expected a rejection')
}

test('publish to a queue uses the default exchange with mapped properties', async () => {
  const stub = stubFetch(() => ({ routed: true }))
  const worker = await mountWorker(main)
  try {
    const answer = await worker.request('rmq.publish', {
      vhost: '/', exchange: '', routingKey: 'jobs', payload: '{"a":1}', persistent: true,
      contentType: 'application/json', headers: { tenant: 'acme', attempt: 2, urgent: true },
      properties: { correlation_id: 'c-1', priority: 5 }
    })
    assert.deepEqual(answer, { sent: 1, routed: 1, unrouted: 0 })
    assert.equal(stub.calls.length, 1)
    const call = stub.calls[0]
    assert.equal(call.method, 'POST')
    assert.equal(new URL(call.url).pathname, '/api/exchanges/%2F/amq.default/publish')
    assert.equal(call.body?.routing_key, 'jobs')
    assert.equal(call.body?.payload, '{"a":1}')
    assert.equal(call.body?.payload_encoding, 'string')
    assert.deepEqual(call.body?.properties, {
      correlation_id: 'c-1', priority: 5, delivery_mode: 2, content_type: 'application/json',
      headers: { tenant: 'acme', attempt: 2, urgent: true }
    })
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); stub.restore() }
})

test('publish repeat sends sequentially and counts unrouted messages', async () => {
  let n = 0
  const stub = stubFetch(() => ({ routed: ++n !== 2 }))
  const worker = await mountWorker(main)
  try {
    const answer = await worker.request('rmq.publish', { vhost: '/', exchange: 'events', routingKey: 'jobs.created', payload: 'x', repeat: 3 })
    assert.deepEqual(answer, { sent: 3, routed: 2, unrouted: 1 })
    assert.equal(stub.calls.length, 3)
    assert.equal(stub.calls.every(c => new URL(c.url).pathname === '/api/exchanges/%2F/events/publish'), true)
    const none = stubFetch(() => ({ routed: false }))
    try {
      assert.deepEqual(await worker.request('rmq.publish', { vhost: '/', exchange: '', routingKey: 'missing', payload: 'x' }), { sent: 1, routed: 0, unrouted: 1 })
    } finally { none.restore() }
  } finally { await worker.deactivate(); stub.restore() }
})

test('publish stops at the first error and reports how many were sent', async () => {
  let n = 0
  const stub = stubFetch(() => ++n === 3 ? new Response(JSON.stringify({ reason: 'boom' }), { status: 500, statusText: 'Internal Server Error' }) : { routed: true })
  const worker = await mountWorker(main)
  try {
    const error = await rejection(worker.request('rmq.publish', { vhost: '/', exchange: '', routingKey: 'jobs', payload: 'x', repeat: 5 }))
    assert.equal(error.code, 'action_failed')
    assert.match(error.message, /Sent 2 of 5 messages/)
    assert.equal(stub.calls.length, 3)
  } finally { await worker.deactivate(); stub.restore() }
})

test('peek asks for requeue and clamps count; purge, delete, declare and close hit their endpoints', async () => {
  const stub = stubFetch(call => call.url.includes('/get')
    ? [{ payload: '{"a":1}', payload_encoding: 'string', payload_bytes: 7, redelivered: false, exchange: '', routing_key: 'jobs', message_count: 2, properties: { delivery_mode: 2 } }]
    : null)
  const worker = await mountWorker(main)
  try {
    const peek = await worker.request('rmq.peek', { vhost: '/', queue: 'jobs', count: 500, requeue: true })
    const body = stub.calls[0].body
    assert.equal(stub.calls[0].method, 'POST')
    assert.equal(new URL(stub.calls[0].url).pathname, '/api/queues/%2F/jobs/get')
    assert.equal(body?.ackmode, 'ack_requeue_true')
    assert.equal(body?.count, 100)
    assert.equal(peek.messages[0].routingKey, 'jobs')
    assert.equal(peek.messages[0].bytes, 7)
    assert.equal(peek.remaining, 3)
    await worker.request('rmq.peek', { vhost: '/', queue: 'jobs', count: 0, requeue: false })
    assert.equal(stub.calls[1].body?.ackmode, 'ack_requeue_false')
    assert.equal(stub.calls[1].body?.count, 1)
    assert.deepEqual(await worker.request('rmq.purge', { vhost: '/', queue: 'jobs' }), { ok: true })
    await worker.request('rmq.deleteQueue', { vhost: '/', queue: 'jobs', ifEmpty: true, ifUnused: true })
    await worker.request('rmq.declareQueue', { vhost: '/', name: 'new', durable: false, autoDelete: true, arguments: { 'x-max-length': 10 } })
    await worker.request('rmq.closeConnection', { name: '127.0.0.1:5000 -> 127.0.0.1:5672' })
    const routes = stub.calls.slice(2).map(c => c.method + ' ' + c.url.replace('http://localhost:15672', ''))
    assert.deepEqual(routes, [
      'DELETE /api/queues/%2F/jobs/contents',
      'DELETE /api/queues/%2F/jobs?if-empty=true&if-unused=true',
      'PUT /api/queues/%2F/new',
      'DELETE /api/connections/127.0.0.1%3A5000%20-%3E%20127.0.0.1%3A5672'
    ])
    assert.deepEqual(stub.calls[4].body, { durable: false, auto_delete: true, arguments: { 'x-max-length': 10 } })
    // RabbitMQ's purge endpoint answers 406 unless Accept allows */*.
    assert.match(stub.calls[2].accept, /\*\/\*/)
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); stub.restore() }
})

test('API errors map to host codes', async () => {
  let status = 404
  const stub = stubFetch(() => new Response(JSON.stringify({ reason: 'no queue' }), { status, statusText: 'x' }))
  const worker = await mountWorker(main)
  try {
    const missing = await rejection(worker.request('rmq.purge', { vhost: '/', queue: 'gone' }))
    assert.equal(missing.code, 'invalid_params')
    assert.match(missing.message, /not found/)
    status = 403
    assert.equal((await rejection(worker.request('rmq.purge', { vhost: '/', queue: 'q' }))).code, 'not_permitted')
    status = 500
    assert.equal((await rejection(worker.request('rmq.purge', { vhost: '/', queue: 'q' }))).code, 'action_failed')
    assert.equal((await rejection(worker.request('rmq.purge', { vhost: '/', queue: '' }))).code, 'invalid_params')
  } finally { await worker.deactivate(); stub.restore() }
})

test('readOnly refuses every action with not_permitted and sends nothing', async () => {
  const stub = stubFetch(() => ({ routed: true }))
  const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
  try {
    const attempts = [
      worker.request('rmq.publish', { vhost: '/', exchange: '', routingKey: 'jobs', payload: 'x' }),
      worker.request('rmq.peek', { vhost: '/', queue: 'jobs', count: 1, requeue: true }),
      worker.request('rmq.purge', { vhost: '/', queue: 'jobs' }),
      worker.request('rmq.deleteQueue', { vhost: '/', queue: 'jobs' }),
      worker.request('rmq.declareQueue', { vhost: '/', name: 'jobs', durable: true, autoDelete: false }),
      worker.request('rmq.closeConnection', { name: 'c' })
    ]
    for (const attempt of attempts) assert.equal((await rejection(attempt)).code, 'not_permitted')
    assert.equal(stub.calls.length, 0)
  } finally { await worker.deactivate(); stub.restore() }
})

const exchangeInput = { vhost: '/', name: 'new exchange', type: 'topic' as const, durable: true, autoDelete: false, internal: true }
const bindingInput = { vhost: '/', source: 'new exchange', destination: 'new queue', destinationType: 'queue' as const, routingKey: '', arguments: { match: true } }
const unbindInput = { vhost: '/', source: 'new exchange', destination: 'other exchange', destinationType: 'exchange' as const, propertiesKey: 'a/b key' }

test('exchange and binding writes map to encoded management routes and bodies', async () => {
  const stub = stubFetch()
  const worker = await mountWorker(main)
  try {
    assert.deepEqual(await worker.request('rmq.declareExchange', exchangeInput), { ok: true })
    assert.deepEqual(await worker.request('rmq.deleteExchange', { vhost: '/', name: exchangeInput.name, ifUnused: true }), { ok: true })
    assert.deepEqual(await worker.request('rmq.bind', bindingInput), { ok: true })
    assert.deepEqual(await worker.request('rmq.unbind', unbindInput), { ok: true })
    assert.deepEqual(stub.calls.map(c => [c.method, new URL(c.url).pathname + new URL(c.url).search, c.body]), [
      ['PUT', '/api/exchanges/%2F/new%20exchange', { type: 'topic', durable: true, auto_delete: false, internal: true, arguments: {} }],
      ['DELETE', '/api/exchanges/%2F/new%20exchange?if-unused=true', undefined],
      ['POST', '/api/bindings/%2F/e/new%20exchange/q/new%20queue', { routing_key: '', arguments: { match: true } }],
      ['DELETE', '/api/bindings/%2F/e/new%20exchange/e/other%20exchange/a%2Fb%20key', undefined]
    ])
  } finally { await worker.deactivate(); stub.restore() }
})
test('topology writes reject invalid fields without sending requests', async () => {
  const stub = stubFetch()
  const worker = await mountWorker(main)
  try {
    for (const patch of [{ vhost: '' }, { name: '' }, { name: 'amq.reserved' }, { name: '한'.repeat(86) }]) {
      assert.equal((await rejection(worker.request('rmq.declareExchange', { ...exchangeInput, ...patch }))).code, 'invalid_params')
      assert.equal((await rejection(worker.request('rmq.deleteExchange', { ...exchangeInput, ...patch }))).code, 'invalid_params')
    }
    assert.equal((await rejection(worker.request('rmq.declareExchange', { ...exchangeInput, type: 'invalid' as never }))).code, 'invalid_params')
    for (const patch of [{ vhost: '' }, { source: '' }, { source: 'amq.default' }, { destination: '' }, { destinationType: 'invalid' as never }]) {
      assert.equal((await rejection(worker.request('rmq.bind', { ...bindingInput, ...patch }))).code, 'invalid_params')
      assert.equal((await rejection(worker.request('rmq.unbind', { ...unbindInput, ...patch }))).code, 'invalid_params')
    }
    assert.equal((await rejection(worker.request('rmq.bind', { ...bindingInput, routingKey: 1 as never }))).code, 'invalid_params')
    assert.equal((await rejection(worker.request('rmq.unbind', { ...unbindInput, propertiesKey: '' }))).code, 'invalid_params')
    assert.equal(stub.calls.length, 0)
  } finally { await worker.deactivate(); stub.restore() }
})
test('topology writes respect readOnly', async () => {
  const stub = stubFetch()
  const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
  try {
    assert.equal((await rejection(worker.request('rmq.declareExchange', exchangeInput))).code, 'not_permitted')
    assert.equal((await rejection(worker.request('rmq.deleteExchange', exchangeInput))).code, 'not_permitted')
    assert.equal((await rejection(worker.request('rmq.bind', bindingInput))).code, 'not_permitted')
    assert.equal((await rejection(worker.request('rmq.unbind', unbindInput))).code, 'not_permitted')
    assert.equal(stub.calls.length, 0)
  } finally { await worker.deactivate(); stub.restore() }
})

test('SQS role tests share one MFA prompt, and a matching answer lets both continue', async () => {
  await testMfa(false)
})

test('cancelling the SQS MFA prompt returns the credential error without contacting STS', async () => {
  await testMfa(true)
})

async function testMfa(cancel: boolean) {
  const requests: string[] = []
  const originalFetch = globalThis.fetch
  globalThis.fetch = async input => new Response(String(input).includes('/api/overview') ? '{}' : '[]')
  const now = Date.parse('2026-12-09T00:00:00Z')
  const serial = 'arn:aws:iam::123456789012:mfa/test'
  const awsEnv: AwsEnv = {
    home: '/fictional', env: {}, now: () => now,
    readFile: async path => path.endsWith('/config')
      ? `[profile test-role]\nrole_arn=arn:aws:iam::123456789012:role/Test\nsource_profile=base\nmfa_serial=${serial}\n`
      : '[base]\naws_access_key_id=AKIDEXAMPLE\naws_secret_access_key=fictional-test-secret\n',
    fetch: async (url, init) => {
      requests.push(url)
      if (url === 'http://sqs.test/') return Response.json({ QueueUrls: ['http://sqs.test/123456789012/orders'] })
      if (new URLSearchParams(init.body).get('TokenCode') !== '123456') return new Response('', { status: 403 })
      return new Response('<Credentials><AccessKeyId>AKIDEXAMPLE</AccessKeyId><SecretAccessKey>fictional-role-secret</SecretAccessKey><SessionToken>fictional-role-token</SessionToken><Expiration>2026-12-10T00:00:00Z</Expiration></Credentials>')
    },
    runProcess: async () => { throw new Error('Unexpected process call') },
  }
  const worker = await mountWorker({
    ...main,
    default: orca => main.default(orca, undefined, opts => ({ ...awsEnv, askMfa: opts?.askMfa })),
  }, { host: mockHost({ results: { 'workspace.readContext': null } }) })
  try {
    const draft = { kind: 'sqs' as const, sqs: { region: 'us-east-1', auth: 'profile' as const, awsProfile: 'test-role', endpoint: 'http://sqs.test' } }
    const first = worker.request('rmq.testProfile', draft)
    const second = worker.request('rmq.testProfile', draft)
    const prompts = () => worker.posts.filter(p => p.event === 'rmq.mfaRequired')
    // Let both requests reach shared credential prompting before answering.
    await new Promise(resolve => setTimeout(resolve, 0))
    assert.equal(prompts().length, 1)
    const { requestId, ...prompt } = prompts()[0].payload as MfaRequired
    assert.deepEqual(prompt, { profile: 'test-role', serial })
    await worker.request('rmq.mfaCode', { requestId: 'unrelated', code: '123456' })
    assert.deepEqual(requests, [])
    await worker.request('rmq.mfaCode', { requestId, code: cancel ? null : '123456' })
    const expected = cancel ? { ok: false, error: 'Could not obtain AWS MFA code' } : { ok: true, queues: 1 }
    assert.deepEqual(await Promise.all([first, second]), [expected, expected])
    assert.equal(requests.length, cancel ? 0 : 4)
    assert.equal(JSON.stringify([worker.posts, worker.logs]).includes('123456"'), false)
  } finally { await worker.deactivate(); globalThis.fetch = originalFetch }
}
