import { atom, read } from 'orca'

export const ideCapabilities = atom<string[]>([])
export const hasIde = (name: string): boolean => read(ideCapabilities).includes(name)
