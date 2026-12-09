import { execFile } from 'node:child_process'
import { readFile } from 'node:fs/promises'
import { homedir } from 'node:os'
import type { AwsEnv } from './credentials'

export function nodeAwsEnv(opts?: { askMfa?: AwsEnv['askMfa'] }): AwsEnv {
  const { process } = globalThis as typeof globalThis & { process: { env: AwsEnv['env']; platform: string } }
  const windows = process.platform === 'win32'
  return {
    home: homedir(),
    env: process.env,
    now: Date.now,
    async readFile(path) {
      try {
        return await readFile(path, 'utf8')
      } catch (error) {
        if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null
        throw new Error('Could not read AWS file')
      }
    },
    fetch: (url, init) => fetch(url, { ...init, redirect: 'error' }),
    runProcess(command, timeoutMs) {
      const file = windows ? 'cmd.exe' : '/bin/sh'
      const args = windows ? ['/d', '/s', '/c', `"${command}"`] : ['-c', command]
      return new Promise((resolve, reject) => {
        execFile(file, args, { timeout: timeoutMs, windowsVerbatimArguments: windows }, (error, stdout) => {
          if (error) reject(new Error('AWS credential_process failed'))
          else resolve(stdout)
        })
      })
    },
    askMfa: opts?.askMfa,
  }
}
