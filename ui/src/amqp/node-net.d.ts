// Minimal Node socket declarations; this plugin has no @types/node dependency.
declare module 'node:net' {
  export interface Socket {
    on(event: 'data', listener: (chunk: Uint8Array) => void): this
    on(event: 'connect' | 'secureConnect' | 'close' | 'end', listener: () => void): this
    on(event: 'error', listener: (error: Error) => void): this
    write(data: Uint8Array): boolean
    destroy(): this
    end(): this
  }
  export function createConnection(options: { host: string; port: number }): Socket
}
declare module 'node:tls' {
  import type { Socket } from 'node:net'
  export function connect(options: { host: string; port: number; servername?: string }): Socket
}
