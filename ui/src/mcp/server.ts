// The plugin's MCP server: Streamable HTTP on 127.0.0.1:15690/mcp (contributes.mcpServers names
// this fixed address). The worker starts it on activate and stops it on deactivate. If the port is
// taken, it logs and the rest of the plugin keeps working.
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import type { OrcaWorkerApi } from 'orca/worker'
import { createRouter, MAX_BODY_BYTES, MCP_PATH, type HttpRequest, type HttpResponse, type Tool } from './router'
import { createTools, type ToolDeps } from './tools'

export const MCP_HOST = '127.0.0.1'
export const MCP_PORT = 15690

export type McpServerHandle = {
  /** The port it listens on, or null when it could not start. */
  ready: Promise<number | null>
  stop: () => Promise<void>
  status: () => { running: boolean; address: string | null; clients: number }
}

type Log = (message: string) => void
type Route = (req: HttpRequest) => Promise<HttpResponse>

const INSTRUCTIONS = 'Tools for the local RabbitMQ broker the Orca RabbitMQ Visualizer plugin watches (Management API). Start with rabbitmq_overview, then rabbitmq_list_queues / rabbitmq_get_queue. rabbitmq_peek_messages requeues what it reads. Publishing and redrive change the broker and can be turned off by the user.'

/** Starts the RabbitMQ tools server. `options.port` 0 picks a free port (tests). */
export function startMcpServer(
  orca: Pick<OrcaWorkerApi, 'log' | 'settings'>,
  deps: Omit<ToolDeps, 'allowWrites'>,
  options: { port?: number; host?: string; retries?: number } = {}
): McpServerHandle {
  const tools = createTools({
    ...deps,
    allowWrites: async () => (await orca.settings.get()).mcpAllowWrites !== false
  })
  return serve(port => routerFor(port, tools), { port: options.port ?? MCP_PORT, host: options.host ?? MCP_HOST, retries: options.retries, log: message => orca.log(message) })
}

export function routerFor(port: number, tools: readonly Tool[]): Route {
  return createRouter({ port, tools, serverInfo: { name: 'rabbitmq', title: 'RabbitMQ Visualizer', version: '1.2.0' }, instructions: INSTRUCTIONS })
}

/** Listens with node:http and answers every request through the router made for the bound port. */
export function serve(makeRoute: (port: number) => Route, options: { port: number; host: string; log: Log; retries?: number; retryMs?: number }): McpServerHandle {
  let route: Route | null = null
  let stopped = false
  const sockets = new Set<import("node:net").Socket>()
  const server = createServer((req, res) => { void handle(req, res) })

  server.on('connection', socket => { sockets.add(socket); socket.once('close', () => sockets.delete(socket)) })

  async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    try {
      const body = await readBody(req)
      if (body === null) return send(res, { status: 413, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: null, error: { code: -32600, message: 'Request body is over 1 MiB.' } }) })
      if (!route) return send(res, { status: 503, headers: {}, body: '' })
      const headers: Record<string, string | undefined> = {}
      for (const [name, value] of Object.entries(req.headers)) headers[name.toLowerCase()] = Array.isArray(value) ? value.join(', ') : value
      send(res, await route({ method: req.method ?? 'GET', path: (req.url ?? '/').split('?')[0], headers, body }))
    } catch (error) {
      options.log('MCP request failed: ' + (error instanceof Error ? error.message : String(error)))
      send(res, { status: 500, headers: {}, body: '' })
    }
  }

  // Retries a busy port for a few seconds: on a hot reload the previous worker may still hold it.
  const retries = options.retries ?? 10
  const retryMs = options.retryMs ?? 500
  let attempts = 0
  let retryTimer: ReturnType<typeof setTimeout> | undefined
  let giveUp = () => {}
  const ready = new Promise<number | null>(resolve => {
    giveUp = () => resolve(null)
    server.on('error', error => {
      if (route !== null) { options.log('MCP server error: ' + error.message); return }
      if (error.code === 'EADDRINUSE' && attempts < retries && !stopped) {
        attempts++
        retryTimer = setTimeout(() => { server.close(); server.listen(options.port, options.host) }, retryMs)
        return
      }
      options.log(error.code === 'EADDRINUSE'
        ? `MCP server not started: ${options.host}:${options.port} is already in use. Agents will not get the RabbitMQ tools; the rest of the plugin keeps working.`
        : `MCP server not started: ${error.message}`)
      resolve(null)
    })
    server.on('listening', () => {
      const address = server.address()
      const port = address && typeof address === 'object' ? address.port : options.port
      route = makeRoute(port)
      if (stopped) { server.close(); resolve(null); return }
      options.log(`MCP server listening on http://${options.host}:${port}${MCP_PATH}`)
      resolve(port)
    })
    // Never keep a process alive on its own account (tests); the Orca worker stays up anyway.
    server.unref()
    server.listen(options.port, options.host)
  })

  async function stop(): Promise<void> {
    stopped = true
    if (route === null) { clearTimeout(retryTimer); giveUp() }
    if (!await ready) return
    await new Promise<void>(resolve => {
      server.close(() => resolve())
      server.closeAllConnections()
    })
  }

  return { ready, stop, status: () => {
    const address = server.address()
    const running = !stopped && server.listening && typeof address === 'object' && address !== null
    return { running, address: running ? `http://${options.host}:${address.port}${MCP_PATH}` : null, clients: running ? sockets.size : 0 }
  } }
}

/** The body as text, or null once it passes the 1 MiB limit (the rest is drained, not kept). */
function readBody(req: IncomingMessage): Promise<string | null> {
  return new Promise((resolve, reject) => {
    const chunks: Uint8Array[] = []
    let size = 0
    let over = false
    req.on('data', chunk => {
      if (over) return
      size += chunk.length
      if (size > MAX_BODY_BYTES) { over = true; chunks.length = 0; return }
      chunks.push(chunk)
    })
    req.on('end', () => {
      if (over) return resolve(null)
      const all = new Uint8Array(size)
      let offset = 0
      for (const chunk of chunks) { all.set(chunk, offset); offset += chunk.length }
      resolve(new TextDecoder().decode(all))
    })
    req.on('error', reject)
  })
}

function send(res: ServerResponse, response: HttpResponse): void {
  res.writeHead(response.status, { ...response.headers, 'cache-control': 'no-store' })
  res.end(response.body)
}
