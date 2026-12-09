// The few parts of Node's fs and path that src/handlers/profiles.ts uses (workspace .env detection).
// The project has no @types/node (the plugin has no npm dependencies), so these stand in for them.
declare module 'node:fs/promises' {
  export function stat(path: string): Promise<{ size: number; isFile(): boolean }>
  export function readFile(path: string, encoding: 'utf8'): Promise<string>
  export function mkdtemp(prefix: string): Promise<string>
  export function writeFile(path: string, data: string): Promise<void>
  export function rm(path: string, options?: { recursive?: boolean; force?: boolean }): Promise<void>
}
declare module 'node:path' {
  export function join(...parts: string[]): string
}
declare module 'node:os' {
  export function tmpdir(): string
  export function homedir(): string
}
declare module 'node:crypto' {
  interface Digest {
    update(data: string): Digest
    digest(): Uint8Array
    digest(encoding: 'hex'): string
  }
  export function createHash(algorithm: string): Digest
  export function createHmac(algorithm: string, key: string | Uint8Array): Digest
}
declare module 'node:child_process' {
  export function execFile(
    file: string,
    args: string[],
    options: { timeout: number; windowsVerbatimArguments: boolean },
    callback: (error: Error | null, stdout: string) => void,
  ): void
}
