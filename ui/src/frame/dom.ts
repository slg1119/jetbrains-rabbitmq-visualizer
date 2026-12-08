// A small virtual DOM for the html panel. The panel's components (src/panel.tsx, src/ui/*) are
// written against Orca's components API; src/frame/orca.ts provides that API inside this frame and
// renders through here. Each render expands the whole tree (components are plain functions) and
// patches the DOM in place, so focus, scroll, caret and <details> state survive re-renders.

export const Fragment: unique symbol = Symbol.for('orca.fragment') as never
export const ELEMENT = Symbol.for('orca.element')

export type Props = Record<string, unknown> & { children?: unknown }
export type VNode = { readonly $$typeof: symbol; type: unknown; props: Props; key?: string | number }

/** Creates an element the way the JSX runtime does: children live in props. */
export function createElement(type: unknown, props: Props | null, key?: string | number): VNode {
  return { $$typeof: ELEMENT, type, props: props ?? {}, key: key ?? (props?.key as string | number | undefined) }
}

/** `h('div', {class: 'x'}, ...children)` for the catalog's own markup. */
export function h(type: unknown, props: Props | null, ...children: unknown[]): VNode {
  const p: Props = { ...(props ?? {}) }
  if (children.length) p.children = children.length === 1 ? children[0] : children
  return createElement(type, p)
}

export const isVNode = (v: unknown): v is VNode => !!v && typeof v === 'object' && (v as VNode).$$typeof === ELEMENT

// ---------------------------------------------------------------------------
// Expansion: components → plain element descriptions

type Text = { t: 'text'; text: string }
type El = { t: 'el'; tag: string; props: Props; key?: string; children: Item[] }
type Item = Text | El

function expand(node: unknown, out: Item[]): void {
  if (node === null || node === undefined || typeof node === 'boolean') return
  if (typeof node === 'string' || typeof node === 'number') { out.push({ t: 'text', text: String(node) }); return }
  if (Array.isArray(node)) { for (const n of node) expand(n, out); return }
  if (!isVNode(node)) { out.push({ t: 'text', text: String(node) }); return }
  const { type, props, key } = node
  if (type === Fragment) { expand(props.children, out); return }
  if (typeof type === 'function') {
    const start = out.length
    expand((type as (p: Props) => unknown)(props), out)
    if (key !== undefined && out.length === start + 1) {
      const only = out[start]
      if (only.t === 'el' && only.key === undefined) only.key = String(key)
    }
    return
  }
  if (typeof type === 'string') {
    const children: Item[] = []
    expand(props.children, children)
    out.push({ t: 'el', tag: type, props, key: key === undefined ? undefined : String(key), children })
    return
  }
  throw new Error(`Cannot render element of type ${String(type)}`)
}

// ---------------------------------------------------------------------------
// Patching

type Live = Node & {
  __key?: string
  __props?: Props
  __handlers?: Record<string, ((e: Event) => void) | undefined>
  __cleanup?: () => void
}

/** Props written to the DOM only when the prop itself changed, so what the person typed or opened stays. */
const LIVE = ['value', 'checked', 'open', 'indeterminate']
const SKIP = new Set(['children', 'key', 'mount', 'init'])
const SVG = new Set(['svg', 'path', 'circle', 'polyline', 'line', 'rect', 'polygon', 'g', 'defs', 'linearGradient', 'stop'])

function sameSlot(node: Live, item: Item) {
  if (item.t === 'text') return node.nodeType === 3
  return node.nodeType === 1 && (node as Element).localName === item.tag
}

function create(item: El): Element & Live {
  const el = (SVG.has(item.tag) ? document.createElementNS('http://www.w3.org/2000/svg', item.tag) : document.createElement(item.tag)) as Element & Live
  const init = item.props.init as Record<string, unknown> | undefined
  if (init) for (const [k, v] of Object.entries(init)) (el as unknown as Record<string, unknown>)[k] = v
  update(el, item, true)
  const mount = item.props.mount as ((el: Element) => (() => void) | void) | undefined
  if (mount) queueMicrotask(() => { if (el.isConnected) el.__cleanup = mount(el) ?? undefined })
  return el
}

const cssName = (k: string) => k.startsWith('--') ? k : k.replace(/[A-Z]/g, c => '-' + c.toLowerCase())

function setStyle(el: HTMLElement, value: unknown, previous: unknown) {
  if (typeof value === 'string' || value == null) { el.setAttribute('style', (value as string) ?? ''); return }
  const next = value as Record<string, string | number | undefined>
  const prev = (typeof previous === 'object' && previous) ? previous as Record<string, unknown> : {}
  for (const k of Object.keys(prev)) if (!(k in next)) el.style.setProperty(cssName(k), '')
  for (const [k, v] of Object.entries(next)) if (prev[k] !== v) el.style.setProperty(cssName(k), v === undefined || v === null ? '' : String(v))
}

function update(el: Element & Live, item: El, fresh = false) {
  const prev = fresh ? {} : (el.__props ?? {})
  const next = item.props
  for (const name of Object.keys(prev)) {
    if (SKIP.has(name) || name in next) continue
    if (name.startsWith('on')) setHandler(el, name, undefined)
    else if (!LIVE.includes(name)) el.removeAttribute(name)
  }
  for (const [name, value] of Object.entries(next)) {
    if (SKIP.has(name)) continue
    if (name.startsWith('on') && name.length > 2) { setHandler(el, name, value as ((e: Event) => void) | undefined); continue }
    const old = prev[name]
    if (!fresh && old === value) continue
    if (name === 'style') { setStyle(el as HTMLElement, value, old); continue }
    if (LIVE.includes(name)) continue // applied after the children: a select's value needs its options
    if (value === false || value === null || value === undefined) el.removeAttribute(name)
    else el.setAttribute(name, value === true ? '' : String(value))
  }
  el.__props = next
  el.__key = item.key
}

function applyLive(el: Element & Live, item: El, prev: Props, fresh: boolean) {
  for (const name of LIVE) {
    if (!(name in item.props)) continue
    const value = item.props[name]
    if (!fresh && prev[name] === value) continue
    const target = el as unknown as Record<string, unknown>
    if (target[name] !== value) target[name] = value
  }
}

function setHandler(el: Element & Live, name: string, handler: ((e: Event) => void) | undefined) {
  const event = name.slice(2).toLowerCase()
  const handlers = el.__handlers ?? (el.__handlers = {})
  if (!(event in handlers)) el.addEventListener(event, e => handlers[event]?.(e))
  handlers[event] = handler
}

function dispose(node: Live) {
  if (node.__cleanup) { try { node.__cleanup() } catch (e) { console.error(e) } node.__cleanup = undefined }
  node.childNodes.forEach(c => dispose(c as Live))
}

function patchChildren(parent: Node, items: Item[]) {
  const old = Array.from(parent.childNodes) as Live[]
  const keyed = new Map<string, Live>()
  const unkeyed: Live[] = []
  for (const n of old) {
    if (n.__key !== undefined) keyed.set((n as Element).localName + '\u0000' + n.__key, n)
    else unkeyed.push(n)
  }
  const used = new Set<Live>()
  let cursor = 0
  items.forEach((item, i) => {
    let node: Live | undefined
    if (item.t === 'el' && item.key !== undefined) {
      node = keyed.get(item.tag + '\u0000' + item.key)
      if (node && used.has(node)) node = undefined
    } else if (cursor < unkeyed.length && sameSlot(unkeyed[cursor], item)) node = unkeyed[cursor++]
    if (node) {
      if (item.t === 'text') { if (node.nodeValue !== item.text) node.nodeValue = item.text }
      else {
        const el = node as Element & Live
        const prev = el.__props ?? {}
        update(el, item)
        if (!item.props.mount) patchChildren(el, item.children)
        applyLive(el, item, prev, false)
      }
    } else if (item.t === 'text') node = document.createTextNode(item.text)
    else {
      const el = create(item)
      if (!item.props.mount) patchChildren(el, item.children) // a mount host's children belong to its mount()
      applyLive(el, item, {}, true)
      node = el
    }
    used.add(node)
    const at = parent.childNodes[i]
    if (at !== node) parent.insertBefore(node, at ?? null)
  })
  for (const n of old) if (!used.has(n)) { dispose(n); parent.removeChild(n) }
}

/** Renders `tree` into `root`, reusing the DOM already there. */
export function render(tree: unknown, root: Element) {
  const items: Item[] = []
  expand(tree, items)
  patchChildren(root, items)
}
