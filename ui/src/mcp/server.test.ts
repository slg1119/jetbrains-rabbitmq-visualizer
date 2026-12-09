import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG, emptySnapshot } from '../model'
import { startMcpServer } from './server'

test('the server answers real HTTP on an injected ephemeral port', async () => {
  const logs: string[] = []
  const orca = { log: (m: string) => { logs.push(m) }, settings: { get: async () => ({}) } } as unknown as Parameters<typeof startMcpServer>[0]
  const handle = startMcpServer(orca, {
    connection: async () => ({ config: { ...DEFAULT_CONFIG }, password: 'guest', readOnly: false }),
    mutate: async () => { throw new Error('not used') },
    snapshot: async () => ({ ...emptySnapshot(DEFAULT_CONFIG.url), status: 'ok' as const, fetchedAt: 1, level: 'ok' as const })
  }, { port: 0 })
  const port = await handle.ready
  try {
    assert.equal(typeof port, 'number')
    assert.deepEqual(handle.status(), { running: true, address: `http://127.0.0.1:${port}/mcp`, clients: 0 })
    assert.ok(logs.some(l => l.includes(`127.0.0.1:${port}/mcp`)))
    const url = `http://127.0.0.1:${port}/mcp`
    const init = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'test', version: '1' } } })
    })
    assert.equal(init.status, 200)
    assert.ok(handle.status().clients >= 1)
    const session = init.headers.get('mcp-session-id')
    assert.ok(session)
    const initialized = (await init.json()).result
    assert.equal(initialized.protocolVersion, '2025-06-18')
    assert.ok(initialized.instructions.startsWith('Start with queue_overview, then queue_list or queue_get.'))
    assert.ok(initialized.instructions.includes('requeues messages'))
    assert.ok(initialized.instructions.includes('raises the receive count'))
    assert.ok(initialized.instructions.includes('refuses queues that could dead-letter'))
    assert.ok(initialized.instructions.includes('writes can be turned off'))

    const call = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'mcp-session-id': session ?? '' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: 'rabbitmq_overview', arguments: {} } })
    })
    const result = (await call.json()).result
    assert.equal(result.isError, false)
    assert.equal(JSON.parse(result.content[0].text).level, 'ok')

    const get = await fetch(url)
    assert.equal(get.status, 405)
    await get.text()
    const evil = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json', origin: 'http://evil.example' }, body: '{}' })
    assert.equal(evil.status, 403)
    await evil.text()
  } finally {
    await handle.stop()
    assert.deepEqual(handle.status(), { running: false, address: null, clients: 0 })
  }
})

test('a busy port is logged and does not throw', async () => {
  const logs: string[] = []
  const orca = { log: (m: string) => { logs.push(m) }, settings: { get: async () => ({}) } } as unknown as Parameters<typeof startMcpServer>[0]
  const deps = {
    connection: async () => ({ config: { ...DEFAULT_CONFIG }, password: '', readOnly: false }),
    mutate: async () => { throw new Error('not used') },
    snapshot: async () => emptySnapshot(DEFAULT_CONFIG.url)
  }
  const first = startMcpServer(orca, deps, { port: 0 })
  const port = await first.ready
  try {
    const second = startMcpServer(orca, deps, { port: port ?? 0, retries: 0 })
    assert.equal(await second.ready, null)
    assert.ok(logs.some(l => l.includes('already in use')))
    await second.stop()
  } finally {
    await first.stop()
  }
})
