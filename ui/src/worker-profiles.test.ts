import { assert, mockHost, mountWorker, test } from 'orca/testing'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import * as main from './worker'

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
