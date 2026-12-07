import { assert, test } from 'orca/testing'
import { createRouter, type HttpRequest, type Tool } from './router'

const PORT = 15690
const echo: Tool = {
  name: 'echo',
  description: 'Echoes its arguments.',
  inputSchema: { type: 'object', properties: { word: { type: 'string' } } },
  annotations: { readOnlyHint: true },
  run: async args => ({ said: args.word ?? null })
}
const broken: Tool = {
  name: 'broken',
  description: 'Always fails.',
  inputSchema: { type: 'object' },
  run: async () => { throw new Error('the broker said no') }
}
const route = createRouter({ port: PORT, tools: [echo, broken], serverInfo: { name: 'rabbitmq', version: '0.1.0' }, newSessionId: () => 'session-1' })

function post(body: unknown, headers: Record<string, string> = {}): HttpRequest {
  return {
    method: 'POST', path: '/mcp',
    headers: { host: `127.0.0.1:${PORT}`, 'content-type': 'application/json', accept: 'application/json, text/event-stream', ...headers },
    body: typeof body === 'string' ? body : JSON.stringify(body)
  }
}

test('initialize echoes a supported protocol version and issues a session id', async () => {
  const res = await route(post({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 't', version: '1' } } }))
  assert.equal(res.status, 200)
  assert.equal(res.headers['content-type'], 'application/json')
  assert.equal(res.headers['mcp-session-id'], 'session-1')
  const body = JSON.parse(res.body)
  assert.equal(body.id, 1)
  assert.equal(body.result.protocolVersion, '2025-03-26')
  assert.deepEqual(body.result.capabilities, { tools: { listChanged: false } })
  assert.equal(body.result.serverInfo.name, 'rabbitmq')
})

test('initialize with an unknown version answers the latest supported one', async () => {
  const res = await route(post({ jsonrpc: '2.0', id: 'a', method: 'initialize', params: { protocolVersion: '1999-01-01' } }))
  assert.equal(JSON.parse(res.body).result.protocolVersion, '2025-06-18')
})

test('notifications get 202 with an empty body; a session id from the client is accepted', async () => {
  const res = await route(post({ jsonrpc: '2.0', method: 'notifications/initialized' }, { 'mcp-session-id': 'whatever' }))
  assert.equal(res.status, 202)
  assert.equal(res.body, '')
  assert.equal(res.headers['mcp-session-id'], undefined)
})

test('ping and tools/list', async () => {
  const ping = JSON.parse((await route(post({ jsonrpc: '2.0', id: 2, method: 'ping' }))).body)
  assert.deepEqual(ping, { jsonrpc: '2.0', id: 2, result: {} })
  const list = JSON.parse((await route(post({ jsonrpc: '2.0', id: 3, method: 'tools/list' }))).body)
  assert.deepEqual(list.result.tools.map((t: { name: string }) => t.name), ['echo', 'broken'])
  assert.deepEqual(list.result.tools[0].annotations, { readOnlyHint: true })
  assert.equal('run' in list.result.tools[0], false)
})

test('tools/call happy path answers compact JSON text', async () => {
  const body = JSON.parse((await route(post({ jsonrpc: '2.0', id: 4, method: 'tools/call', params: { name: 'echo', arguments: { word: 'hi' } } }))).body)
  assert.deepEqual(body.result, { content: [{ type: 'text', text: '{"said":"hi"}' }], isError: false })
})

test('a throwing tool becomes an isError result, not a JSON-RPC error', async () => {
  const body = JSON.parse((await route(post({ jsonrpc: '2.0', id: 5, method: 'tools/call', params: { name: 'broken', arguments: {} } }))).body)
  assert.equal(body.error, undefined)
  assert.deepEqual(body.result, { content: [{ type: 'text', text: 'the broker said no' }], isError: true })
})

test('unknown tool is -32602, unknown method is -32601', async () => {
  const tool = JSON.parse((await route(post({ jsonrpc: '2.0', id: 6, method: 'tools/call', params: { name: 'nope' } }))).body)
  assert.equal(tool.error.code, -32602)
  const method = JSON.parse((await route(post({ jsonrpc: '2.0', id: 7, method: 'resources/list' }))).body)
  assert.equal(method.error.code, -32601)
  assert.equal(method.id, 7)
})

test('batches answer an array without the notifications; parse errors are -32700', async () => {
  const res = await route(post([
    { jsonrpc: '2.0', id: 1, method: 'ping' },
    { jsonrpc: '2.0', method: 'notifications/initialized' },
    { jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: 'echo', arguments: { word: 'x' } } }
  ]))
  const body = JSON.parse(res.body)
  assert.equal(Array.isArray(body), true)
  assert.deepEqual(body.map((r: { id: number }) => r.id), [1, 2])
  const allNotifications = await route(post([{ jsonrpc: '2.0', method: 'notifications/initialized' }]))
  assert.equal(allNotifications.status, 202)
  const bad = await route(post('{not json'))
  assert.equal(bad.status, 400)
  assert.equal(JSON.parse(bad.body).error.code, -32700)
  const invalid = JSON.parse((await route(post({ id: 9, method: 'ping' }))).body)
  assert.equal(invalid.error.code, -32600)
})

test('bad Origin or Host is 403 (DNS rebinding); loopback origins pass', async () => {
  const ping = { jsonrpc: '2.0', id: 1, method: 'ping' }
  assert.equal((await route(post(ping, { origin: 'https://evil.example' }))).status, 403)
  assert.equal((await route(post(ping, { origin: 'http://localhost:9999' }))).status, 403)
  assert.equal((await route(post(ping, { host: 'evil.example:15690' }))).status, 403)
  assert.equal((await route(post(ping, { host: '127.0.0.1:80' }))).status, 403)
  assert.equal((await route({ ...post(ping), headers: { 'content-type': 'application/json' } })).status, 403)
  assert.equal((await route(post(ping, { origin: 'http://localhost:15690', host: 'localhost:15690' }))).status, 200)
  assert.equal((await route(post(ping, { origin: 'http://127.0.0.1:15690' }))).status, 200)
})

test('GET and DELETE are 405, other paths 404, non-JSON bodies 415, over 1 MiB 413', async () => {
  const get = await route({ ...post(''), method: 'GET', body: '' })
  assert.equal(get.status, 405)
  assert.equal(get.headers.allow, 'POST')
  assert.equal((await route({ ...post(''), method: 'DELETE', body: '' })).status, 405)
  assert.equal((await route({ ...post({}), path: '/other' })).status, 404)
  assert.equal((await route(post('x', { 'content-type': 'text/plain' }))).status, 415)
  assert.equal((await route(post('"' + 'a'.repeat(1024 * 1024) + '"'))).status, 413)
})
