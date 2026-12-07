// The few parts of Node's `node:http` that src/mcp/server.ts uses. The project has no @types/node
// (the plugin has no npm dependencies), so these declarations stand in for them.
declare module 'node:http' {
  interface IncomingMessage {
    method?: string
    url?: string
    headers: Record<string, string | string[] | undefined>
    on(event: 'data', listener: (chunk: Uint8Array) => void): this
    on(event: 'end' | 'close', listener: () => void): this
    on(event: 'error', listener: (error: Error) => void): this
    resume(): this
  }
  interface ServerResponse {
    writeHead(status: number, headers?: Record<string, string | number>): this
    end(body?: string | Uint8Array): this
  }
  interface Server {
    listen(port: number, host: string, callback?: () => void): this
    on(event: 'listening', listener: () => void): this
    close(callback?: (error?: Error) => void): this
    closeAllConnections(): void
    address(): { port: number; address: string; family: string } | string | null
    on(event: 'error', listener: (error: Error & { code?: string }) => void): this
    unref(): this
  }
  export function createServer(handler: (req: IncomingMessage, res: ServerResponse) => void): Server
}
