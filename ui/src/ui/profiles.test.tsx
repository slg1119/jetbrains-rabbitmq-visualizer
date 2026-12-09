import { assert, mockHost, mount, mountWorker, test } from 'orca/testing'
import * as panel from '../panel'
import * as main from '../worker'
import { healthy } from '../fixtures'

/** Stubs fetch for the worker: an empty healthy broker; records the URLs it calls. */
function stubFetch() {
  const original = globalThis.fetch
  const urls: string[] = []
  globalThis.fetch = async input => {
    urls.push(String(input))
    return new Response(JSON.stringify(String(input).includes('/api/overview') ? { cluster_name: 'rabbit@local' } : []))
  }
  return { urls, restore: () => { globalThis.fetch = original } }
}

/** The panel on its own host, its requests answered by the real worker on another host. */
async function panelWithWorker(options: Parameters<typeof mockHost>[0] = {}) {
  const workerHost = mockHost({ ...options, results: { 'workspace.readContext': null, ...options.results } })
  const worker = await mountWorker(main, { host: workerHost })
  const asked: { name: string; input: unknown }[] = []
  const forward = (name: string) => (input: unknown) => { asked.push({ name, input }); return worker.request(name as 'rmq.snapshot', input as undefined) }
  const names = ['rmq.snapshot', 'rmq.refresh', 'rmq.profiles.list', 'rmq.profiles.save', 'rmq.profiles.saveDetected', 'rmq.profiles.delete', 'rmq.profiles.activate', 'rmq.testProfile', 'rmq.watchlist']
  const view = await mount(panel, { host: mockHost({ requests: Object.fromEntries(names.map(n => [n, forward(n)])) }) })
  return { host: workerHost, worker, view, asked }
}

test('adding a profile with a password stores it in secrets, and switching profile calls activate', async () => {
  const stub = stubFetch()
  const { host, worker, view, asked } = await panelWithWorker()
  try {
    await view.press({ type: 'Button', text: 'Default' })
    await view.press({ text: 'Manage profiles' })
    await view.press({ text: 'Add profile' })
    await view.type({ label: 'Name' }, 'Local copy', { replace: true })
    await view.type({ label: 'Management URL' }, 'http://127.0.0.1:15672', { replace: true })
    await view.type({ label: 'Username' }, 'guest', { replace: true })
    await view.type({ label: 'Profile password' }, 'guest-pw', { replace: true })
    assert.equal(view.valueOf({ label: 'Read-only' }), false)
    await view.press({ text: 'Save profile' })
    await view.settled()
    assert.equal(host.data().secrets['password:local-copy'], 'guest-pw')
    assert.deepEqual(host.data().storage.profiles, [{ id: 'local-copy', name: 'Local copy', url: 'http://127.0.0.1:15672', username: 'guest', vhost: '', readOnly: false }])
    assert.ok(view.find({ text: 'Local copy', type: 'Text' }))
    // No password is ever drawn.
    assert.equal(JSON.stringify(view.tree()).includes('guest-pw'), false)

    await view.press({ type: 'Button', text: 'Default' })
    await view.press({ type: 'Button', text: 'Local copy' })
    await view.settled()
    assert.deepEqual(asked.filter(a => a.name === 'rmq.profiles.activate').map(a => a.input), [{ id: 'local-copy' }])
    assert.equal(host.data().storage.activeProfile, 'local-copy')
    assert.equal(stub.urls.at(-1)?.startsWith('http://127.0.0.1:15672/'), true)
    const status = host.callsOf('statusBar.update').at(-1) as { text: string }
    assert.equal(status.text.startsWith('[Local copy] '), true)
    assert.ok(view.find({ type: 'Button', text: 'Local copy' }))
    assert.ok(view.find({ text: 'Active' }))
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount(); await worker.deactivate(); stub.restore() }
})

test('a production-looking profile starts read-only and warns when unticked', async () => {
  const view = await mount(panel, { host: mockHost({ requests: { 'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy } }) })
  try {
    await view.press({ type: 'Button', text: 'Default' })
    await view.press({ text: 'Manage profiles' })
    await view.press({ text: 'Add profile' })
    await view.type({ label: 'Name' }, 'EU prod', { replace: true })
    assert.equal(view.valueOf({ label: 'Read-only' }), true)
    assert.equal(view.find({ text: /looks like a production broker/ }), null)
    await view.toggle({ label: 'Read-only' })
    assert.equal(view.valueOf({ label: 'Read-only' }), false)
    assert.ok(view.find({ text: /looks like a production broker/ }))
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('the SQS editor switches authentication fields and shows a password input for stored keys', async () => {
  const stub = stubFetch()
  const { host, worker, view } = await panelWithWorker()
  try {
    await view.press({ type: 'Button', text: 'Default' })
    await view.press({ text: 'Manage profiles' })
    await view.press({ text: 'Add profile' })
    await view.press({ text: 'Amazon SQS' })
    assert.equal(view.find({ label: 'Management URL' }), null)
    assert.ok(view.find({ label: 'Region' }))
    assert.ok(view.find({ label: 'Access key ID' }))
    assert.equal(view.find({ label: 'Secret access key' })?.props.type, 'password')
    assert.equal(view.find({ label: 'Session token' })?.props.type, 'password')
    assert.ok(view.find({ text: /requests\/day at the current interval/ }))
    await view.press({ text: 'AWS profile' })
    assert.equal(view.find({ label: 'Secret access key' }), null)
    await view.type({ label: 'AWS profile name' }, 'orders-prod')
    assert.equal(view.valueOf({ label: 'Read-only' }), true)
    await view.press({ text: 'Access keys' })
    await view.type({ label: 'Name' }, 'Development SQS')
    await view.type({ label: 'Region' }, 'us-east-1', { replace: true })
    await view.type({ label: 'Access key ID' }, 'EXAMPLE000000000')
    await view.type({ label: 'Secret access key' }, 'fictional-key-for-tests')
    await view.press({ text: 'Save profile' })
    await view.settled()
    assert.ok(host.data().secrets['aws:development-sqs'])
    assert.equal(JSON.stringify(view.tree()).includes('fictional-key-for-tests'), false)
    await view.press({ text: 'Edit' })
    await view.settled()
    assert.equal(view.find({ label: 'Secret access key' })?.props.placeholder, 'unchanged')
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount(); await worker.deactivate(); stub.restore() }
})

test('a detected workspace profile shows the badge and can be saved as a profile', async () => {
  const detected = { id: 'ws-env-host-15672', name: 'Workspace: api', url: 'http://env-host:15672', username: 'app', vhost: '', workspace: 'api', files: ['.env'], source: 'RABBITMQ_URL' }
  const snap = { ...healthy, profile: { id: detected.id, name: detected.name, kind: 'workspace' as const, url: detected.url, username: 'app', vhost: '', readOnly: false, pinned: false, detected } }
  const saves: unknown[] = []
  const view = await mount(panel, { host: mockHost({ requests: {
    'rmq.snapshot': () => snap, 'rmq.refresh': () => snap,
    'rmq.profiles.saveDetected': input => { saves.push(input); return { profiles: [{ id: 'api', name: 'api', url: detected.url, username: 'app', vhost: '', readOnly: false, hasPassword: true }], activeId: 'default', pinned: false, current: snap.profile, id: 'api' } }
  } }) })
  try {
    assert.ok(view.find({ text: 'Detected from .env' }))
    assert.ok(view.find({ type: 'Button', text: detected.name }))
    await view.press({ text: 'Save as profile' })
    assert.equal(saves.length, 1)
    assert.ok(view.find({ text: 'Saved as "api".' }))
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})
