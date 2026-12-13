import { atom, read } from 'orca'
import type { PeekMessage } from '../actions'

declare module 'orca' {
  interface PluginRequests {
    'ide.saveRmq': { input: { title: string; vhost: string; queue: string; message: PeekMessage }; output: { path: string } }
  }
}

export const ideCapabilities = atom<string[]>([])
export const hasIde = (name: string): boolean => read(ideCapabilities).includes(name)
