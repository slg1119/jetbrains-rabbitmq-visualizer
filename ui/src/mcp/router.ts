// Minimal MCP Streamable HTTP transport as a pure function: one HTTP request in, one HTTP response
// out. No sockets here (src/mcp/server.ts adds node:http), so tests call it directly.
// POST /mcp carries JSON-RPC 2.0 (one message or a batch) and is always answered with
// application/json; there is no SSE stream, so GET and DELETE answer 405.

export const MCP_PATH = '/mcp'
export const MAX_BODY_BYTES = 1024 * 1024
export const MAX_BATCH = 64
export const SUPPORTED_PROTOCOL_VERSIONS = ['2025-11-25', '2025-06-18', '2025-03-26', '2024-11-05'] as const
const LATEST_PROTOCOL_VERSION = '2025-06-18'

export type HttpRequest = {
  method: string
  /** Path without the query string. */
  path: string
  /** Lower-case header names. */
  headers: Record<string, string | undefined>
  body: string
}
export type HttpResponse = { status: number; headers: Record<string, string>; body: string }

export type JsonSchema = Record<string, unknown>
export type ToolAnnotations = {
  title?: string
  readOnlyHint?: boolean
  destructiveHint?: boolean
  idempotentHint?: boolean
  openWorldHint?: boolean
}
export type Tool = {
  name: string
  title?: string
  description: string
  inputSchema: JsonSchema
  annotations?: ToolAnnotations
  /** Answers a JSON value (sent as compact JSON text) or throws: the message becomes an isError result. */
  run: (args: Record<string, unknown>) => Promise<unknown>
}

export type RouterOptions = {
  /** The port the server listens on: only Host / Origin values naming it on 127.0.0.1 or localhost pass. */
  port: number
  tools: readonly Tool[]
  serverInfo: { name: string; title?: string; version: string }
  instructions?: string
  newSessionId?: () => string
}

type Id = string | number | null
type JsonRpcResponse = { jsonrpc: '2.0'; id: Id } & ({ result: unknown } | { error: { code: number; message: string; data?: unknown } })

export const ErrorCode = {
  ParseError: -32700,
  InvalidRequest: -32600,
  MethodNotFound: -32601,
  InvalidParams: -32602,
  InternalError: -32603
} as const

class RpcError extends Error {
  constructor(readonly code: number, message: string) { super(message) }
}

const JSON_HEADERS = { 'content-type': 'application/json' }

function rpcError(id: Id, code: number, message: string): JsonRpcResponse {
  return { jsonrpc: '2.0', id, error: { code, message } }
}

function reply(status: number, payload: unknown, headers: Record<string, string> = {}): HttpResponse {
  return { status, headers: { ...JSON_HEADERS, ...headers }, body: JSON.stringify(payload) }
}

/** An HTTP-level refusal with a JSON-RPC error body (no request id is known yet). */
function refuse(status: number, code: number, message: string, headers: Record<string, string> = {}): HttpResponse {
  return reply(status, rpcError(null, code, message), headers)
}

export function allowedHosts(port: number): string[] {
  return [`127.0.0.1:${port}`, `localhost:${port}`]
}

export function allowedOrigins(port: number): string[] {
  return allowedHosts(port).map(host => `http://${host}`)
}

const isObject = (v: unknown): v is Record<string, unknown> => !!v && typeof v === 'object' && !Array.isArray(v)
const isId = (v: unknown): v is string | number => typeof v === 'string' || (typeof v === 'number' && Number.isFinite(v))

export function createRouter(options: RouterOptions): (req: HttpRequest) => Promise<HttpResponse> {
  const hosts = allowedHosts(options.port)
  const origins = allowedOrigins(options.port)
  const newSessionId = options.newSessionId ?? (() => globalThis.crypto.randomUUID())
  const tools = new Map(options.tools.map(tool => [tool.name, tool]))

  async function call(method: string, params: Record<string, unknown>): Promise<unknown> {
    switch (method) {
      case 'initialize': {
        const asked = params.protocolVersion
        const protocolVersion = typeof asked === 'string' && (SUPPORTED_PROTOCOL_VERSIONS as readonly string[]).includes(asked)
          ? asked : LATEST_PROTOCOL_VERSION
        return {
          protocolVersion,
          capabilities: { tools: { listChanged: false } },
          serverInfo: options.serverInfo,
          ...(options.instructions ? { instructions: options.instructions } : {})
        }
      }
      case 'ping':
        return {}
      case 'tools/list':
        return {
          tools: options.tools.map(({ name, title, description, inputSchema, annotations }) =>
            ({ name, ...(title ? { title } : {}), description, inputSchema, ...(annotations ? { annotations } : {}) }))
        }
      case 'tools/call': {
        const name = params.name
        if (typeof name !== 'string') throw new RpcError(ErrorCode.InvalidParams, 'tools/call needs a tool name.')
        const tool = tools.get(name)
        if (!tool) throw new RpcError(ErrorCode.InvalidParams, `Unknown tool: ${name}`)
        const args = params.arguments
        if (args !== undefined && args !== null && !isObject(args)) {
          return toolError('arguments must be an object.')
        }
        try {
          const value = await tool.run(isObject(args) ? args : {})
          return { content: [{ type: 'text', text: JSON.stringify(value ?? null) }], isError: false }
        } catch (error) {
          return toolError(error instanceof Error ? error.message : String(error))
        }
      }
      default:
        throw new RpcError(ErrorCode.MethodNotFound, `Method not found: ${method}`)
    }
  }

  /** One JSON-RPC message → its response, or null for a notification or a client response. */
  async function handleMessage(message: unknown): Promise<JsonRpcResponse | null> {
    if (!isObject(message) || message.jsonrpc !== '2.0') return rpcError(null, ErrorCode.InvalidRequest, 'Invalid JSON-RPC 2.0 message.')
    const hasId = 'id' in message && message.id !== undefined
    if (typeof message.method !== 'string') {
      // A response from the client (to a request we never send): accepted and ignored.
      if (hasId && ('result' in message || 'error' in message)) return null
      return rpcError(isId(message.id) ? message.id : null, ErrorCode.InvalidRequest, 'Invalid JSON-RPC 2.0 message.')
    }
    if (!hasId) return null // notification: notifications/initialized, notifications/cancelled, …
    if (!isId(message.id)) return rpcError(null, ErrorCode.InvalidRequest, 'id must be a string or a number.')
    const id = message.id
    if (message.params !== undefined && !isObject(message.params)) return rpcError(id, ErrorCode.InvalidParams, 'params must be an object.')
    try {
      return { jsonrpc: '2.0', id, result: await call(message.method, isObject(message.params) ? message.params : {}) }
    } catch (error) {
      if (error instanceof RpcError) return rpcError(id, error.code, error.message)
      return rpcError(id, ErrorCode.InternalError, error instanceof Error ? error.message : String(error))
    }
  }

  return async function route(req: HttpRequest): Promise<HttpResponse> {
    // DNS rebinding protection: only this machine's loopback names, on our port.
    const host = req.headers.host?.toLowerCase()
    if (!host || !hosts.includes(host)) return refuse(403, ErrorCode.InvalidRequest, 'Forbidden: bad Host header.')
    const origin = req.headers.origin
    if (origin !== undefined && !origins.includes(origin.toLowerCase())) return refuse(403, ErrorCode.InvalidRequest, 'Forbidden: bad Origin header.')
    if (req.path !== MCP_PATH) return refuse(404, ErrorCode.InvalidRequest, `Not found: use POST ${MCP_PATH}.`)
    if (req.method !== 'POST') return refuse(405, ErrorCode.InvalidRequest, 'Method not allowed: this server only answers POST (no SSE stream, no session delete).', { allow: 'POST' })
    const type = req.headers['content-type']
    if (type !== undefined && !/^application\/json\b/i.test(type.trim())) return refuse(415, ErrorCode.InvalidRequest, 'Content-Type must be application/json.')
    if (new TextEncoder().encode(req.body).length > MAX_BODY_BYTES) return refuse(413, ErrorCode.InvalidRequest, 'Request body is over 1 MiB.')

    let parsed: unknown
    try { parsed = JSON.parse(req.body) }
    catch { return refuse(400, ErrorCode.ParseError, 'Parse error: the body is not JSON.') }

    const batch = Array.isArray(parsed)
    const messages = batch ? parsed as unknown[] : [parsed]
    if (messages.length === 0) return refuse(400, ErrorCode.InvalidRequest, 'Empty batch.')
    if (messages.length > MAX_BATCH) return refuse(400, ErrorCode.InvalidRequest, `Batch is over ${MAX_BATCH} messages.`)

    const initializing = messages.some(m => isObject(m) && m.method === 'initialize' && 'id' in m)
    // Stateless: any Mcp-Session-Id is accepted afterwards; a new one is issued on initialize.
    const headers: Record<string, string> = initializing ? { 'mcp-session-id': newSessionId() } : {}
    const responses = (await Promise.all(messages.map(handleMessage))).filter((r): r is JsonRpcResponse => r !== null)
    if (responses.length === 0) return { status: 202, headers, body: '' }
    return reply(200, batch ? responses : responses[0], headers)
  }
}

function toolError(message: string) {
  return { content: [{ type: 'text', text: message }], isError: true }
}
