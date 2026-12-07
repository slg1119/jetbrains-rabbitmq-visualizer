// The `orca` module inside the html panel (src/frame/index.html maps the bare specifier here).
// It provides the slice of Orca's components-panel API that src/panel.tsx and src/ui/* use, on top
// of the frame API (window.orca): atoms, the component catalog (./catalog), the worker bridge,
// storage, settings, secrets, files and shell. Rendering is a full re-render per batch of changes
// (./dom patches the DOM in place).
import type { OrcaFrameApi } from 'orca/frame'
import { render, Fragment, createElement } from './dom.ts'
export { Fragment }
export * from './catalog.ts'

type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue }
type Disposable = { dispose(): void }
type PersistScope = 'memory' | 'plugin' | 'workspace' | 'storage'
type AtomOptions<T> = { persist?: PersistScope; version?: number; migrate?: (stored: JsonValue, fromVersion: number) => T }

const frame = () => (globalThis as { orca?: OrcaFrameApi }).orca

// ---------------------------------------------------------------------------
// Atoms

export type Atom<T> = { readonly __orcaAtom: T; readonly __orcaWritable: true }
type Cell = { key?: string; value: unknown; persist?: PersistScope; derive?: () => unknown }

const cells = new Map<string, Cell>()
let persisted: Record<string, JsonValue> = {}
const STATE_KEY = 'panel.state'
let rendering = false

/** Loads the values `persist: 'plugin'` atoms start from; call before the panel module is imported. */
export async function loadPersisted() {
  try {
    const value = await frame()?.storage.get(STATE_KEY)
    if (value && typeof value === 'object' && !Array.isArray(value)) persisted = value as Record<string, JsonValue>
  } catch (e) { console.warn('panel state unavailable', e) }
}

let saveTimer: ReturnType<typeof setTimeout> | undefined
function persist(cell: Cell) {
  if (!cell.key || cell.persist !== 'plugin') return
  persisted = { ...persisted, [cell.key]: cell.value as JsonValue }
  clearTimeout(saveTimer)
  saveTimer = setTimeout(() => { void frame()?.storage.set(STATE_KEY, persisted).catch((e: unknown) => console.warn('panel state not saved', e)) }, 300)
}

export function atom<T>(keyOrInitial: string | T, initial?: T, options?: AtomOptions<T>): Atom<T> {
  if (arguments.length < 2) return { value: keyOrInitial } as unknown as Atom<T>
  const key = keyOrInitial as string
  const existing = cells.get(key)
  if (existing) return existing as unknown as Atom<T>
  const cell: Cell = { key, value: initial, persist: options?.persist }
  if (cell.persist === 'plugin' && key in persisted) cell.value = persisted[key]
  cells.set(key, cell)
  return cell as unknown as Atom<T>
}
export function derived<T>(compute: () => T): Atom<T> {
  return { derive: compute, value: undefined } as unknown as Atom<T>
}
export function read<T>(a: Atom<T> | { readonly __orcaAtom: T }): T {
  const cell = a as unknown as Cell
  return (cell.derive ? cell.derive() : cell.value) as T
}
export function set<T>(a: Atom<T>, value: T) {
  if (rendering) throw new Error('set() while rendering')
  const cell = a as unknown as Cell
  if (Object.is(cell.value, value)) return
  cell.value = value
  persist(cell)
  schedule()
}
export function update<T>(a: Atom<T>, updater: (previous: T) => T) {
  set(a, updater(read(a)))
}

// ---------------------------------------------------------------------------
// Rendering

let root: Element | null = null
let component: (() => unknown) | null = null
let queued = false

export function schedule() {
  if (queued || !root) return
  queued = true
  queueMicrotask(flush)
}
function flush() {
  queued = false
  if (!root || !component) return
  rendering = true
  try { render(createElement(component, {}), root) }
  catch (e) {
    console.error(e)
    root.textContent = `The panel failed to render: ${e instanceof Error ? e.message : String(e)}`
  } finally { rendering = false }
}
/** Mounts the panel's component into `element` and keeps it current. */
export function mount(c: () => unknown, element: Element = document.getElementById('root')!) {
  component = c
  root = element
  flush()
}

// ---------------------------------------------------------------------------
// The panel context (setup(ctx))

export type PanelContext = { subscriptions: Disposable[]; signal: AbortSignal; visible: Atom<boolean>; panel: { id: string } }

export function createContext(id: string): { ctx: PanelContext; close(): void } {
  const controller = new AbortController()
  const visible = atom(isVisible())
  const subscriptions: Disposable[] = []
  const refresh = () => set(visible, isVisible())
  document.addEventListener('visibilitychange', refresh)
  window.addEventListener('resize', refresh)
  return {
    ctx: { subscriptions, signal: controller.signal, visible, panel: { id } },
    close() {
      controller.abort()
      document.removeEventListener('visibilitychange', refresh)
      window.removeEventListener('resize', refresh)
      for (const s of subscriptions.splice(0)) { try { s.dispose() } catch (e) { console.error(e) } }
    }
  }
}
function isVisible() {
  return document.visibilityState === 'visible' && window.innerWidth > 0 && window.innerHeight > 0
}

// ---------------------------------------------------------------------------
// Services: the frame API under the names components panels use

const missing = (what: string) => () => Promise.reject(Object.assign(new Error(`${what} is not available here`), { code: 'not_permitted', retryable: false }))

export const plugin = {
  request: (name: string, input?: JsonValue, options?: { timeoutMs?: number; signal?: AbortSignal }) =>
    frame()?.plugin ? frame()!.plugin.request(name as never, input as never, options) : missing('The worker')(),
  on: (event: string, handler: (payload: JsonValue) => void): Disposable =>
    frame()?.plugin ? frame()!.plugin.on(event as never, handler as never) : { dispose() {} }
}
export const storage = {
  get: (key: string) => frame()?.storage.get(key) ?? Promise.resolve(null),
  set: (key: string, value: JsonValue) => frame()?.storage.set(key, value) ?? Promise.resolve(),
  delete: (key: string) => frame()?.storage.delete(key) ?? Promise.resolve(),
  keys: () => frame()?.storage.keys() ?? Promise.resolve([]),
  onDidChange: (listener: (change: { key: string }) => void): Disposable => frame()?.storage.onDidChange(listener) ?? { dispose() {} }
}
export const settings = {
  get: ((key?: string) => {
    const f = frame()
    if (!f) return Promise.resolve(key === undefined ? {} : undefined)
    return key === undefined ? f.settings.get() : f.settings.get(key)
  }) as { (): Promise<Record<string, JsonValue>>; (key: string): Promise<JsonValue | undefined> },
  set: (key: string, value: JsonValue) => frame()?.settings.set(key, value) ?? Promise.resolve(),
  onDidChange: (listener: (change: { key: string }) => void): Disposable => frame()?.settings.onDidChange(listener) ?? { dispose() {} }
}
export const secrets = {
  get: (key: string) => frame()?.secrets.get(key) ?? Promise.resolve(null),
  set: (key: string, value: string) => frame()?.secrets.set(key, value) ?? missing('Secrets')(),
  delete: (key: string) => frame()?.secrets.delete(key) ?? Promise.resolve()
}
export const files = {
  saveAs: (options: { suggestedName?: string; mimeType?: string; data: string | ArrayBuffer }) =>
    frame()?.files ? frame()!.files!.saveAs(options) : missing('Saving files')()
}
export const shell = {
  openExternal: (url: string) => frame()?.shell ? frame()!.shell!.openExternal(url) : (window.open(url, '_blank', 'noopener'), Promise.resolve({ opened: true }))
}
export function on(event: string, handler: (payload: unknown) => void): Disposable {
  return frame()?.on(event as never, handler as never) ?? { dispose() {} }
}
export const host = {
  call: (method: string, params?: unknown, options?: unknown) => frame()?.host ? (frame()!.host.call as (...a: unknown[]) => Promise<unknown>)(method, params, options) : missing(method)(),
  has: (method: string) => !!frame()?.host?.has?.(method)
}
export const api = { get major() { return frame()?.api.major ?? 1 }, get minor() { return frame()?.api.minor ?? 0 } }

const theme = { colorScheme: (document.documentElement.classList.contains('light') ? 'light' : 'dark') as 'light' | 'dark' }
export const env = {
  get locale() { return frame()?.locale ?? navigator.language },
  get theme() { return theme },
  client: 'desktop' as const
}
/** Follows Orca's light/dark switch: re-renders and tells listeners (the flow canvas repaints). */
export function watchTheme() {
  const apply = (scheme: 'light' | 'dark') => { if (theme.colorScheme !== scheme) { theme.colorScheme = scheme; schedule() } }
  new MutationObserver(() => apply(document.documentElement.classList.contains('light') ? 'light' : 'dark'))
    .observe(document.documentElement, { attributes: true, attributeFilter: ['class'] })
  on('theme', p => apply((p as { colorScheme: 'light' | 'dark' }).colorScheme))
}
export const ui = { catalog: 4, has: () => true }
export function h(type: unknown, props: Record<string, unknown> | null, ...children: unknown[]) {
  return createElement(type, children.length ? { ...(props ?? {}), children } : props)
}
