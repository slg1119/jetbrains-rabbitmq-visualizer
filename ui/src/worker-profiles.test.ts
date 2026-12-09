import { assert, mockHost, mountWorker, test } from 'orca/testing'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import * as main from './worker'
import { createProfiles } from './handlers/profiles'
import { DEFAULT_CONFIG } from './model'

type Seen = { url: string; auth: string; method: string }
/** Stubs fetch: an empty healthy broker; records every call's URL and decoded Basic credentials. */
function stubFetch() {
  const original = globalThis.fetch
  const calls: Seen[] = []
  globalThis.fetch = async (input, init) => {
    const header = String((init?.headers as Record<string, string> | undefined)?.authorization ?? '')
    calls.push({ url: String(input), auth: atob(header.replace(/^Basic /, '')), method: init?.method ?? 'GET' })
    const url = String(input)
    const body = url.includes('/api/overview') ? { cluster_name: 'rabbit@test', rabbitmq_version: '4.1.0' } : url.includes('/api/queues') ? [{ name: 'jobs', vhost: '/', messages: 7, messages_ready: 7 }] : url.includes('/api/exchanges/') ? { routed: true } : []
    return new Response(JSON.stringify(body))
  }
  return { calls, restore: () => { globalThis.fetch = original } }
}

const localCopy = { id: 'local-copy', name: 'Local copy', url: 'http://other-host:15672', username: 'bob', vhost: '', readOnly: false }
const lastStatus = (host: ReturnType<typeof mockHost>) => host.callsOf('statusBar.update').at(-1) as { text: string; tooltip: string; tone: string }
const noContext = { 'workspace.readContext': null }

test('activate switches the URL and credentials fetch uses, the status bar prefix and the history key', async () => {
  const stub = stubFetch()
  const host = mockHost({ results: noContext, storage: { profiles: [localCopy] }, secrets: { password: 'default-pw', 'password:local-copy': 'bob-pw' }, settings: { username: 'admin' } })
  const worker = await mountWorker(main, { host })
  try {
    await worker.request('rmq.refresh')
    assert.equal(stub.calls.every(c => c.url.startsWith('http://localhost:15672/') && c.auth === 'admin:default-pw'), true)
    assert.equal(lastStatus(host).text, '7 msgs')
    stub.calls.length = 0
    const state = await worker.request('rmq.profiles.activate', { id: 'local-copy' })
    assert.equal(state.activeId, 'local-copy')
    assert.equal(state.current.name, 'Local copy')
    assert.equal(stub.calls.length > 0, true)
    assert.equal(stub.calls.every(c => c.url.startsWith('http://other-host:15672/') && c.auth === 'bob:bob-pw'), true)
    assert.equal(lastStatus(host).text, '[Local copy] 7 msgs')
    assert.equal(lastStatus(host).tone, 'success')
    assert.equal(lastStatus(host).tooltip.startsWith('Profile Local copy · http://other-host:15672\n'), true)
    const snap = await worker.request('rmq.snapshot')
    assert.equal(snap.profile?.id, 'local-copy')
    assert.equal(snap.url, 'http://other-host:15672')
    const data = host.data()
    assert.equal(data.storage.activeProfile, 'local-copy')
    assert.ok(data.storage.history, 'Default history stays under "history"')
    assert.ok(data.storage['history:local-copy'], 'the profile has its own history key')
    // Back to Default: no prefix.
    await worker.request('rmq.profiles.activate', { id: 'default' })
    assert.equal(lastStatus(host).text, '7 msgs')
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); stub.restore() }
})

test('watchlist is per profile', async () => {
  const stub = stubFetch()
  const host = mockHost({ results: noContext, storage: { profiles: [localCopy], activeProfile: 'local-copy', watchlist: [{ vhost: '/', name: 'default-q' }] } })
  const worker = await mountWorker(main, { host })
  try {
    assert.deepEqual((await worker.request('rmq.watchlist', {})).entries, [])
    await worker.request('rmq.watchlist', { entries: [{ vhost: '/', name: 'jobs' }] })
    assert.deepEqual(host.data().storage['watchlist:local-copy'], [{ vhost: '/', name: 'jobs' }])
    assert.deepEqual(host.data().storage.watchlist, [{ vhost: '/', name: 'default-q' }])
    const snap = await worker.request('rmq.refresh')
    assert.deepEqual(snap.watched.map(w => w.name), ['jobs'])
  } finally { await worker.deactivate(); stub.restore() }
})

test('a read-only profile refuses rmq.publish without calling RabbitMQ', async () => {
  const stub = stubFetch()
  const host = mockHost({ results: noContext, storage: { profiles: [{ ...localCopy, readOnly: true }], activeProfile: 'local-copy' } })
  const worker = await mountWorker(main, { host })
  try {
    stub.calls.length = 0
    const error = await worker.request('rmq.publish', { vhost: '/', exchange: '', routingKey: 'jobs', payload: 'x' }).then(() => null, e => e as { code: string; message: string })
    assert.equal(error?.code, 'not_permitted')
    assert.equal(stub.calls.some(c => c.method === 'POST'), false)
    assert.equal((await worker.request('rmq.snapshot')).profile?.readOnly, true)
  } finally { await worker.deactivate(); stub.restore() }
})

test('profiles.save stores the password in secrets and testProfile reports the cluster', async () => {
  const stub = stubFetch()
  const host = mockHost({ results: noContext })
  const worker = await mountWorker(main, { host })
  try {
    const saved = await worker.request('rmq.profiles.save', { name: 'Prod EU', url: 'https://prod-mq:15671/', username: 'ro', vhost: '/', readOnly: true, password: 's3cret' })
    assert.equal(saved.id, 'prod-eu')
    assert.equal(host.data().secrets['password:prod-eu'], 's3cret')
    assert.equal(saved.profiles[0].hasPassword, true)
    assert.equal(JSON.stringify(saved).includes('s3cret'), false)
    const ok = await worker.request('rmq.testProfile', { id: 'prod-eu' })
    assert.deepEqual(ok, { ok: true, url: 'https://prod-mq:15671', cluster: 'rabbit@test', version: '4.1.0' })
    assert.equal(stub.calls.at(-1)?.auth, 'ro:s3cret')
    const form = await worker.request('rmq.testProfile', { url: 'http://form:15672', username: 'f', password: 'fp' })
    assert.equal(form.ok, true)
    assert.equal(stub.calls.at(-1)?.url.startsWith('http://form:15672/api/overview'), true)
    await worker.request('rmq.profiles.delete', { id: 'prod-eu' })
    assert.equal(host.data().secrets['password:prod-eu'], undefined)
    assert.deepEqual(host.data().storage.profiles, [])
    assert.equal(worker.logs.some(l => l.includes('s3cret')), false)
  } finally { await worker.deactivate(); stub.restore() }
})

const sqsEndpoint = 'http://sqs.test'
const sqsInput = { kind: 'sqs' as const, name: 'Development SQS', sqs: { region: 'us-east-1', auth: 'keys' as const, accessKeyId: 'EXAMPLE000000000', endpoint: sqsEndpoint } }
const sqsKey = 'aws:development-sqs'
const fictionalSecret = 'fictional-key-for-tests'
const fictionalToken = 'fictional-token-for-tests'

test('SQS keys stay in secrets across save, blank edits and deletion', async () => {
  const stub = stubFetch()
  const host = mockHost({ results: noContext })
  const worker = await mountWorker(main, { host })
  try {
    const saved = await worker.request('rmq.profiles.save', { ...sqsInput, secretAccessKey: fictionalSecret, sessionToken: fictionalToken })
    const list = await worker.request('rmq.profiles.list')
    assert.equal(list.profiles[0].hasAwsSecret, true)
    const visible = JSON.stringify([saved, list, host.data().storage, worker.posts, worker.logs])
    assert.equal(visible.includes(fictionalSecret), false)
    assert.equal(visible.includes(fictionalToken), false)
    const expected = { secretAccessKey: fictionalSecret, sessionToken: fictionalToken }
    assert.deepEqual(JSON.parse(String(host.data().secrets[sqsKey])), expected)
    await worker.request('rmq.profiles.save', { ...sqsInput, id: saved.id })
    await worker.request('rmq.profiles.save', { ...sqsInput, id: saved.id, secretAccessKey: '', sessionToken: '' })
    assert.deepEqual(JSON.parse(String(host.data().secrets[sqsKey])), expected)
    await worker.request('rmq.profiles.delete', { id: saved.id })
    assert.equal(host.data().secrets[sqsKey], undefined)
  } finally { await worker.deactivate(); stub.restore() }
})


test('an SQS profile is selectable, polls every 30 seconds by default, and reuses its provider until edited', async () => {
  const calls: { action: string; body: Record<string, unknown> }[] = []
  const originalFetch = globalThis.fetch
  const originalTimeout = globalThis.setTimeout
  const delays: number[] = []
  globalThis.setTimeout = ((callback: () => void, delay?: number) => {
    if (delay && delay >= 2_000) delays.push(delay)
    return originalTimeout(callback, delay)
  }) as typeof setTimeout
  const region = 'us-east-1'
  const arn = (name: string) => `arn:aws:sqs:${region}:123456789012:${name}`
  const url = (name: string) => `${sqsEndpoint}/123456789012/${name}`
  globalThis.fetch = async (input, init) => {
    const headers = new Headers(init?.headers)
    const parsedUrl = new URL(String(input))
    if (parsedUrl.origin !== sqsEndpoint && parsedUrl.hostname !== 'monitoring.us-east-1.amazonaws.com') {
      return new Response(parsedUrl.pathname.startsWith('/api/overview') ? '{}' : '[]')
    }
    const action = headers.get('x-amz-target')?.split('.').at(-1) ?? ''
    const body = JSON.parse(String(init?.body))
    calls.push({ action, body })
    const queue = body.QueueUrl?.split('/').at(-1)
    switch (action) {
      case 'ListQueues': return Response.json({ QueueUrls: (body.MaxResults === 1 ? ['orders'] : ['orders', 'orders-dlq']).map(url) })
      case 'GetQueueAttributes': return Response.json({ Attributes: {
        QueueArn: arn(queue),
        ApproximateNumberOfMessages: queue === 'orders' ? '120' : '12',
        ...(queue === 'orders' ? { RedrivePolicy: JSON.stringify({ deadLetterTargetArn: arn('orders-dlq'), maxReceiveCount: '2' }) } : {}),
      } })
      case 'GetMetricData': return Response.json({ MetricDataResults: [] })
      default: throw new Error('Unexpected SQS request')
    }
  }
  const host = mockHost({ results: noContext, settings: { pollSeconds: 5 }, storage: {
    'watchlist:development-sqs': [{ vhost: region, name: 'orders' }],
  } })
  const worker = await mountWorker(main, { host })
  try {
    const input = { ...sqsInput, sqs: { ...sqsInput.sqs, cloudwatchRates: true }, secretAccessKey: fictionalSecret }
    const saved = await worker.request('rmq.profiles.save', input)
    assert.deepEqual(await worker.request('rmq.testProfile', { id: saved.id }), { ok: true, queues: 1 })
    assert.deepEqual(calls[0], { action: 'ListQueues', body: { MaxResults: 1 } })
    const state = await worker.request('rmq.profiles.activate', { id: saved.id })
    assert.equal(state.current.id, saved.id)
    const snapshot = await worker.request('rmq.refresh')
    assert.equal(snapshot.status, 'ok')
    assert.equal(snapshot.broker, 'sqs')
    assert.ok(worker.posts.some(post => post.event === 'rmq.updated' &&
      (post.payload as { broker?: string })?.broker === 'sqs'))
    assert.equal(lastStatus(host).text, '[Development SQS] orders 120 · DLQ 12')
    assert.equal(delays.at(-1), 30_000)
    assert.equal(calls.filter(call => call.action === 'GetMetricData').length, 2)
    await worker.request('rmq.refresh')
    assert.equal(calls.filter(call => call.action === 'GetMetricData').length, 2)

    await worker.request('rmq.profiles.save', { ...input, id: saved.id, readOnly: true, sqs: { ...input.sqs, queuePrefix: 'orders' } })
    assert.equal(calls.filter(call => call.action === 'GetMetricData').length, 4)
    assert.deepEqual(calls.filter(call => call.action === 'ListQueues').at(-1)?.body, { MaxResults: 1000, QueueNamePrefix: 'orders' })
    await assert.rejects(() => worker.request('rmq.purge', { vhost: region, queue: 'orders' }), /readOnly/)
    assert.equal(calls.some(call => call.action === 'PurgeQueue'), false)
  } finally {
    await worker.deactivate()
    globalThis.fetch = originalFetch
    globalThis.setTimeout = originalTimeout
  }
})

test('an active SQS profile missing its secret is visible and reports a safe error', async () => {
  const stub = stubFetch()
  const profile = { ...sqsInput, id: 'development-sqs', url: sqsEndpoint, username: '', vhost: '', readOnly: false }
  const host = mockHost({ results: noContext, storage: { profiles: [profile], activeProfile: profile.id } })
  const worker = await mountWorker(main, { host })
  try {
    const snap = await worker.request('rmq.refresh')
    assert.equal(snap.broker, 'sqs')
    assert.equal(snap.error, 'No secret access key saved for Development SQS')
    assert.equal((await worker.request('rmq.profiles.list')).current.id, profile.id)
    assert.equal(stub.calls.length, 0)
  } finally { await worker.deactivate(); stub.restore() }
})

test('SQS testProfile uses the injected tester and keeps draft credentials out of storage and answers', async () => {
  const host = mockHost({ results: noContext })
  const calls: unknown[] = []
  const worker = await mountWorker({
    default(orca) {
      const profiles = createProfiles(orca)
      profiles.register({ connection: async () => ({ config: DEFAULT_CONFIG, readOnly: false, active: await profiles.active() }), poll: async () => {} })
      profiles.setSqsTester(async (profile, secret) => {
        calls.push({ profile, secret })
        return calls.length === 3 ? { ok: false, error: `Rejected ${secret?.sessionToken}` } : { ok: true, queues: 3 }
      })
    }
  }, { host })
  try {
    const saved = await worker.request('rmq.profiles.save', { ...sqsInput, secretAccessKey: fictionalSecret, sessionToken: fictionalToken })
    assert.deepEqual(await worker.request('rmq.testProfile', { id: saved.id }), { ok: true, queues: 3 })
    const persisted = saved.profiles.map(({ hasPassword, hasAwsSecret, ...profile }) => profile)[0]
    assert.deepEqual(calls[0], { profile: persisted, secret: { secretAccessKey: fictionalSecret, sessionToken: fictionalToken } })
    assert.deepEqual(await worker.request('rmq.testProfile', { ...sqsInput, id: saved.id, secretAccessKey: 'fictional-draft-key' }), { ok: true, queues: 3 })
    assert.deepEqual(calls[1], { profile: persisted, secret: { secretAccessKey: 'fictional-draft-key', sessionToken: fictionalToken } })
    assert.equal(JSON.parse(String(host.data().secrets[sqsKey])).secretAccessKey, fictionalSecret)
    const refused = await worker.request('rmq.testProfile', { id: saved.id })
    assert.equal(refused.ok, false)
    assert.equal(JSON.stringify(refused).includes(fictionalToken), false)
  } finally { await worker.deactivate() }
})

test('workspace.changed with a local .env activates the detected profile until a profile is pinned', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'rmq-env-'))
  await writeFile(join(dir, '.env'), '# app\nexport RABBITMQ_URL="amqp://env%40user:env-pa55@env-host:5672/%2F"\n')
  await writeFile(join(dir, '.env.local'), 'RABBITMQ_URL=amqp://ignored:x@ignored/\nRABBITMQ_VHOST=\n')
  const stub = stubFetch()
  const workspaces = [
    { id: 'wt-1', kind: 'worktree', name: 'api', path: dir, branch: 'main', hostId: 'local' },
    { id: 'wt-ssh', kind: 'worktree', name: 'remote', path: dir, branch: 'main', hostId: 'ssh:box' }
  ]
  const host = mockHost({ results: { ...noContext, 'workspace.list': { workspaces, truncated: false } }, storage: { profiles: [localCopy], activeProfile: 'local-copy' } })
  const worker = await mountWorker(main, { host })
  const context = (workspaceId: string) => ({ context: { workspaceId, branch: 'main', displayName: workspaceId, terminals: [] } })
  try {
    await worker.request('rmq.refresh')
    assert.equal(lastStatus(host).text, '[Local copy] 7 msgs')
    await worker.emit('workspace.changed', context('wt-1'))
    stub.calls.length = 0
    const snap = await worker.request('rmq.refresh')
    assert.equal(snap.profile?.kind, 'workspace')
    assert.equal(snap.profile?.name, 'Workspace: api')
    assert.deepEqual(snap.profile?.detected?.files, ['.env', '.env.local'])
    assert.equal(snap.profile?.vhost, '', '.env.local sets RABBITMQ_VHOST to empty: first file wins only for variables .env set')
    assert.equal(stub.calls.every(c => c.url.startsWith('http://env-host:15672/') && c.auth === 'env@user:env-pa55'), true)
    assert.equal(lastStatus(host).text, '[Workspace: api] 7 msgs')
    // The password never leaves the worker.
    assert.equal(JSON.stringify(worker.posts).includes('env-pa55'), false)
    assert.equal(JSON.stringify(await worker.request('rmq.profiles.list')).includes('env-pa55'), false)
    assert.equal(worker.logs.some(l => l.includes('env-pa55')), false)

    // Choosing a saved profile pins it; the detected one stays offered.
    await worker.request('rmq.profiles.activate', { id: 'local-copy' })
    assert.equal(host.data().storage.pinnedProfile, true)
    assert.equal(lastStatus(host).text, '[Local copy] 7 msgs')
    assert.equal((await worker.request('rmq.snapshot')).profile?.detected?.name, 'Workspace: api')
    // Choosing the detected one unpins.
    await worker.request('rmq.profiles.activate', { id: snap.profile!.id })
    assert.equal(host.data().storage.pinnedProfile, false)
    assert.equal(lastStatus(host).text, '[Workspace: api] 7 msgs')

    // Save as profile keeps the in-memory password in secrets.
    const saved = await worker.request('rmq.profiles.saveDetected', {})
    assert.equal(saved.id, 'api')
    assert.equal(host.data().secrets['password:api'], 'env-pa55')

    // An SSH workspace is never read: back to the stored profile.
    await worker.emit('workspace.changed', context('wt-ssh'))
    await worker.request('rmq.refresh')
    assert.equal(lastStatus(host).text, '[Local copy] 7 msgs')
    assert.equal((await worker.request('rmq.snapshot')).profile?.detected, null)
    assert.deepEqual(worker.refusals, [])
  } finally { await worker.deactivate(); stub.restore(); await rm(dir, { recursive: true, force: true }) }
})

test('autoDetectEnv off ignores the workspace .env', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'rmq-env-'))
  await writeFile(join(dir, '.env'), 'AMQP_URL=amqp://u:p@env-host/\n')
  const stub = stubFetch()
  const host = mockHost({ results: { ...noContext, 'workspace.list': { workspaces: [{ id: 'wt-1', kind: 'folder', name: 'api', path: dir, branch: null, hostId: null }], truncated: false } }, settings: { autoDetectEnv: false } })
  const worker = await mountWorker(main, { host })
  try {
    await worker.emit('workspace.changed', { context: { workspaceId: 'wt-1', branch: '', displayName: 'api', terminals: [] } })
    const snap = await worker.request('rmq.refresh')
    assert.equal(snap.profile?.kind, 'default')
    assert.equal(snap.profile?.detected, null)
  } finally { await worker.deactivate(); stub.restore(); await rm(dir, { recursive: true, force: true }) }
})
