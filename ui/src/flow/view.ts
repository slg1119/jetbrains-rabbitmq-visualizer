// The live flow view: the Flow tab of the RabbitMQ panel (src/frame) and the standalone demo page
// (src/flow/index.html). It asks the worker for `rmq.flow` every `flowSeconds` while it is visible
// (one request at a time, never while hidden or paused), eases rates and positions between ticks and
// animates particles with requestAnimationFrame. Outside Orca (or with ?demo) it runs on the
// fictional broker in ./fixtures. mountFlow() returns a function that stops everything it started.
import type { FlowEdge, FlowGraph, FlowNode, FlowRequest } from '../flow-model'
import { tapTargetOf } from '../flow-model'
import type { TapTarget } from '../protocol-tap'
import { computeLayout, compact, ease, edgeGeometry, hitEdge, hitNode, visibleGraph, KIND_TITLE, type Box, type EdgeGeom, type Layout, type Order } from './layout'
import { draw, readPalette, FONT } from './render'
import { TapFeed, type TapSource } from './tap-feed'

type Source = TapSource & {
  flow(request: FlowRequest): Promise<FlowGraph>
  vhosts(): Promise<string[]>
  settings(): Promise<{ flowSeconds: number; vhost: string; warnAt: number; dangerAt: number }>
  onSettings(listener: () => void): { dispose(): void }
  demo: boolean
}

const DEFAULT_SECONDS = 2
const PREFS_KEY = 'rmq.flow.prefs'
const MARKUP = `
  <header class="flow-toolbar">
    <span class="flow-meta">Group by</span><div id="groupControls" class="group-controls"></div>
    <details class="view-menu"><summary aria-label="View options">···</summary><div class="view-popup">
      <label class="field"><span>Virtual host</span><select id="vhost" aria-label="Virtual host"><option value="">All vhosts</option></select></label>
      <label class="toggle"><input type="checkbox" id="hideIdle"> Hide idle</label>
      <button type="button" id="pause" class="btn" aria-pressed="false">Pause</button>
    </div></details>
  </header>
  <div class="statusline"><span id="counts"></span><span id="status" class="status" aria-live="polite">Loading…</span></div>
  <div id="notice" class="notice" hidden></div>
  <div id="error" class="error" role="alert" hidden></div>
  <section class="flow-graph-panel f1-glass">
  <div id="stage" class="stage">
    <canvas id="canvas" role="img" aria-label="Live message flow"></canvas>
    <div id="empty" class="empty" hidden></div>
  </div>
  <footer class="flow-legend"><span class="legend-path">Highlighted path</span><span class="legend-threshold">Over threshold</span><span class="legend-dead">Dead-letter route</span></footer>
  </section>
  <section id="details" class="details" aria-label="Selection" hidden></section>
  <section id="tap" class="tap" aria-label="Tapped messages" hidden></section>
  <div id="tooltip" class="tooltip" role="tooltip" hidden></div>`

// ---------------------------------------------------------------------------
// Data sources

async function makeSource(): Promise<Source> {
  const demo = new URLSearchParams(location.search).has('demo') || typeof window.orca?.plugin?.request !== 'function'
  if (demo) {
    const { demoGraph, demoTap } = await import('./fixtures.ts')
    const t0 = Date.now()
    let previous: string[] | undefined
    return {
      demo: true,
      async flow(request) {
        const graph = demoGraph((Date.now() - t0) / 1000 + 40, request, previous)
        previous = graph.nodes.filter(n => !n.more).map(n => n.id)
        return graph
      },
      async vhosts() { return ['/', 'staging'] },
      async settings() { return { flowSeconds: DEFAULT_SECONDS, vhost: '', warnAt: 1000, dangerAt: 10000 } },
      onSettings() { return { dispose() {} } },
      ...demoTap()
    }
  }
  const orca = window.orca
  return {
    demo: false,
    flow: request => orca.plugin.request('rmq.flow', request, { timeoutMs: 20_000 }),
    async vhosts() {
      const answer = await orca.plugin.request('rmq.list', { kind: 'vhosts' })
      return (answer.rows as { name?: unknown }[]).map(r => String(r.name ?? '')).filter(Boolean)
    },
    async settings() {
      const all = await orca.settings.get().catch(() => ({} as Record<string, unknown>))
      const seconds = typeof all.flowSeconds === 'number' && Number.isFinite(all.flowSeconds) ? all.flowSeconds : DEFAULT_SECONDS
      return { flowSeconds: Math.max(1, Math.min(60, seconds)), vhost: typeof all.vhost === 'string' ? all.vhost : '', warnAt: typeof all.warnAt === 'number' ? all.warnAt : 1000, dangerAt: typeof all.dangerAt === 'number' ? all.dangerAt : 10000 }
    },
    onSettings: listener => orca.settings.onDidChange(() => listener()),
    tapStart: target => orca.plugin.request('rmq.tap.start', target),
    tapPoll: input => orca.plugin.request('rmq.tap.poll', input),
    tapStop: input => orca.plugin.request('rmq.tap.stop', input)
  }
}

export type FlowToolbarState = {
  groupBy: 'prefix' | 'none'
  canExpand: boolean
  onGroupBy: (value: 'prefix' | 'none') => void
  onExpand: () => void
  onCollapse: () => void
}
type RenderToolbar = (root: HTMLElement, state: FlowToolbarState) => void

// Native equivalent for the dependency-free standalone demo.
function demoToolbar(root: HTMLElement, state: FlowToolbarState) {
  if (!root.children.length) root.innerHTML = '<div role="group" aria-label="Group by" class="flow-chips"><button type="button" class="btn">Prefix</button><button type="button" class="btn">None</button></div><button type="button" class="btn">Expand all</button><button type="button" class="btn">Collapse all</button>'
  const [prefix, none, expand, collapse] = root.querySelectorAll('button')
  prefix.setAttribute('aria-pressed', String(state.groupBy === 'prefix'))
  none.setAttribute('aria-pressed', String(state.groupBy === 'none'))
  prefix.onclick = () => state.onGroupBy('prefix')
  none.onclick = () => state.onGroupBy('none')
  expand.disabled = collapse.disabled = !state.canExpand
  expand.onclick = state.onExpand
  collapse.onclick = state.onCollapse
}

type Prefs = { vhost: string; hideIdle: boolean; groupBy: 'prefix' | 'none'; expand: string[] }
function loadPrefs(): Prefs {
  try {
    const raw = JSON.parse(localStorage.getItem(PREFS_KEY) ?? '{}') as Partial<Prefs>
    return { vhost: typeof raw.vhost === 'string' ? raw.vhost : '', hideIdle: raw.hideIdle === true, groupBy: raw.groupBy === 'none' ? 'none' : 'prefix', expand: Array.isArray(raw.expand) ? raw.expand.filter(id => typeof id === 'string') : [] }
  } catch { return { vhost: '', hideIdle: false, groupBy: 'prefix', expand: [] } }
}
function savePrefs(prefs: Prefs) {
  try { localStorage.setItem(PREFS_KEY, JSON.stringify(prefs)) } catch { /* storage may be off in browser clients */ }
}

type Ref = { node?: string; edge?: string }

/** Draws the flow view into `root` (its children are replaced); the result stops and empties it. */
export function mountFlow(root: HTMLElement, renderToolbar: RenderToolbar = demoToolbar, onOpenQueue?: (target: {kind: "queue"; vhost: string; name: string}) => void): () => void {
  let closed = false
  let stop = () => {}
  root.classList.add('rmq-flow')
  root.innerHTML = MARKUP
  start(root, renderToolbar, onOpenQueue, f => { stop = f }, () => closed).catch(error => {
    const el = root.querySelector<HTMLElement>('#error')
    if (el) { el.hidden = false; el.textContent = `The flow view failed to start: ${error instanceof Error ? error.message : String(error)}` }
    console.error(error)
  })
  return () => { closed = true; stop(); root.replaceChildren(); root.classList.remove('rmq-flow', 'demo', 'tapping') }
}

async function start(root: HTMLElement, renderToolbar: RenderToolbar, onOpenQueue: ((target: {kind: "queue"; vhost: string; name: string}) => void) | undefined, onStop: (stop: () => void) => void, closed: () => boolean) {
  const $ = <T extends HTMLElement>(id: string) => root.querySelector('#' + id) as T
  const source = await makeSource()
  if (closed()) return
  const stage = $<HTMLDivElement>('stage')
  const canvas = $<HTMLCanvasElement>('canvas')
  const ctx = canvas.getContext('2d')!
  const vhostSelect = $<HTMLSelectElement>('vhost')
  const hideIdle = $<HTMLInputElement>('hideIdle')
  const groupControls = $<HTMLDivElement>('groupControls')
  const pauseButton = $<HTMLButtonElement>('pause')
  const statusEl = $<HTMLSpanElement>('status')
  const noticeEl = $<HTMLDivElement>('notice')
  const errorEl = $<HTMLDivElement>('error')
  const emptyEl = $<HTMLDivElement>('empty')
  const tooltip = $<HTMLDivElement>('tooltip')
  const details = $<HTMLElement>('details')
  const tapRoot = $<HTMLElement>('tap')
  if (source.demo) root.classList.add('demo')

  const prefs = loadPrefs()
  hideIdle.checked = prefs.hideIdle
  let warnAt = 1000, dangerAt = 10000
  let seconds = DEFAULT_SECONDS
  let palette = readPalette(root)
  let graph: FlowGraph | null = null
  let lastOk = 0
  let error: string | null = null
  let order: Order | null = null
  let layout: Layout | null = null
  let geoms: EdgeGeom[] = []
  const boxes = new Map<string, Box>()
  const rates = new Map<string, number>()
  const nodes = new Map<string, FlowNode>()
  let hover: Ref | null = null
  let selected: Ref | null = null
  let initialSelection = true
  let paused = false
  let visible = true
  let flying = false
  let refreshPending = false
  let timer: ReturnType<typeof setTimeout> | undefined
  let raf = 0
  let last = 0
  let time = 0
  let moving = false
  let tap: TapFeed | null = null

  // --- polling --------------------------------------------------------------

  const request = (): FlowRequest => ({ ...(vhostSelect.value ? { vhost: vhostSelect.value } : {}), groupBy: prefs.groupBy, expand: [...prefs.expand] })
  function schedule(ms = seconds * 1000) {
    clearTimeout(timer)
    if (paused || !visible) return
    timer = setTimeout(() => void tick(), ms)
  }
  async function tick(force = false) {
    if (!visible || closed() || (paused && !force)) return
    if (flying) { if (force) refreshPending = true; return }
    clearTimeout(timer)
    flying = true
    try {
      const next = await source.flow(request())
      if (refreshPending || closed()) return
      graph = next
      lastOk = Date.now()
      error = null
      rebuild()
    } catch (e) {
      error = e instanceof Error ? e.message : String(e)
    } finally {
      flying = false
      renderChrome()
      if (refreshPending) { refreshPending = false; void tick(true) }
      else schedule()
    }
  }

  // --- layout ---------------------------------------------------------------

  function rebuild() {
    if (!graph) return
    const keep = selected?.node ?? null
    const view = visibleGraph(graph, hideIdle.checked, keep)
    nodes.clear()
    for (const n of view.nodes) nodes.set(n.id, n)
    const width = Math.max(240, stage.clientWidth)
    ctx.font = `500 11px ${FONT}`
    layout = computeLayout(view.nodes, view.edges, width, order, text => ctx.measureText(text).width)
    order = layout.order
    for (const id of [...boxes.keys()]) if (!layout.boxes.has(id)) boxes.delete(id)
    for (const [id, b] of layout.boxes) {
      const cur = boxes.get(id)
      if (!cur) boxes.set(id, { ...b })
      else { cur.w = b.w; cur.kind = b.kind }
    }
    for (const g of layout.edges) if (!rates.has(g.key)) rates.set(g.key, 0)
    for (const key of [...rates.keys()]) if (!layout.edges.some(g => g.key === key)) rates.delete(key)
    if (selected?.node && !nodes.has(selected.node)) selected = null
    if (selected?.edge && !layout.edges.some(g => g.key === selected!.edge)) selected = null
    if (initialSelection && !selected && prefs.expand.length) {
      const expanded = view.nodes.find(n => n.group?.members.some(m => m.shown))
      if (expanded) selected = { node: expanded.id }
    }
    initialSelection = false
    moving = true
    resize()
    renderDetails()
    canvas.setAttribute('aria-label', summary(view.nodes, view.edges))
    wake()
  }

  function resize() {
    const dpr = window.devicePixelRatio || 1
    const w = Math.max(240, stage.clientWidth)
    const h = Math.max(120, layout?.height ?? 0)
    if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
      canvas.width = Math.round(w * dpr)
      canvas.height = Math.round(h * dpr)
      canvas.style.width = `${w}px`
      canvas.style.height = `${h}px`
    }
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  }

  /** Moves the drawn boxes towards the layout and re-samples edges while anything moves. */
  function stepBoxes(dt: number) {
    if (!layout || !moving) return
    let still = true
    for (const [id, target] of layout.boxes) {
      const b = boxes.get(id)!
      b.x = ease(b.x, target.x, dt, 0.18); b.y = ease(b.y, target.y, dt, 0.18); b.h = ease(b.h, target.h, dt, 0.18)
      if (Math.abs(b.x - target.x) > 0.3 || Math.abs(b.y - target.y) > 0.3 || Math.abs(b.h - target.h) > 0.3) still = false
    }
    if (still) for (const [id, target] of layout.boxes) Object.assign(boxes.get(id)!, target)
    geoms = layout.edges.map(g => edgeGeometry(g.edge, boxes.get(g.edge.from)!, boxes.get(g.edge.to)!))
    moving = !still
  }

  // --- animation ------------------------------------------------------------

  function frame(now: number) {
    raf = 0
    if (!visible) return
    const dt = last ? Math.min(0.1, (now - last) / 1000) : 0.016
    last = now
    if (!paused) {
      time += dt
      for (const g of layout?.edges ?? []) rates.set(g.key, ease(rates.get(g.key) ?? 0, g.edge.rate, dt))
      stepBoxes(dt)
    } else stepBoxes(1)
    paint()
    if (!paused) raf = requestAnimationFrame(frame)
  }
  function paint() {
    if (!layout) { ctx.clearRect(0, 0, canvas.width, canvas.height); return }
    draw(ctx, { layout: { ...layout, edges: geoms }, boxes, nodes, rates, palette, time, hover, selected, expand: prefs.expand, warnAt, dangerAt }, canvas.width, canvas.height)
  }
  function wake() {
    if (!visible) return
    if (paused) { last = 0; frame(performance.now()); return }
    if (!raf) { last = 0; raf = requestAnimationFrame(frame) }
  }

  // --- visibility -----------------------------------------------------------

  function updateVisibility() {
    const now = document.visibilityState === 'visible' && stage.clientWidth > 0 && stage.clientHeight > 0
    if (now === visible) return
    visible = now
    tap?.setVisible(visible)
    if (!visible) { clearTimeout(timer); cancelAnimationFrame(raf); raf = 0; return }
    if (Date.now() - lastOk > seconds * 1000) void tick(); else schedule()
    wake()
  }
  document.addEventListener('visibilitychange', updateVisibility)
  let observedWidth = 0
  const resizes = new ResizeObserver(() => { updateVisibility(); if (visible && graph && stage.clientWidth !== observedWidth) { observedWidth = stage.clientWidth; rebuild() } })
  resizes.observe(stage)
  const leave = () => { tap?.close(); clearTimeout(timer) }
  window.addEventListener('pagehide', leave)

  // --- chrome ---------------------------------------------------------------

  function renderChrome() {
    errorEl.hidden = !error
    errorEl.textContent = error ?? ''
    noticeEl.hidden = !graph?.notice
    noticeEl.textContent = graph?.notice ?? ''
    const groups = graph?.nodes.filter(n => n.group) ?? []
    const queueCount = groups.reduce((sum, n) => sum + n.group!.count, 0) +
      (graph?.nodes.filter(n => n.kind === 'queue' && !n.group && !n.groupId).length ?? 0)
    renderToolbar(groupControls, {
      groupBy: prefs.groupBy,
      canExpand: prefs.groupBy === 'prefix' && groups.length > 0,
      onGroupBy: changeGrouping,
      onExpand: expandAll,
      onCollapse: collapseAll
    })
    emptyEl.hidden = !graph || graph.nodes.length > 0
    emptyEl.textContent = graph && !graph.nodes.length ? 'Nothing on this vhost yet: no exchanges, queues or connections.' : ''
    if (!graph) { $('counts').textContent = ''; statusEl.classList.remove('live'); statusEl.textContent = error ? '' : 'Loading…'; return }
    const parts = [
      ...(prefs.groupBy === 'prefix' ? [`${groups.length} groups`] : []),
      `${queueCount} queues`,
      paused ? 'Paused' : graph.ratesMode === 'none' ? 'No rates' : `Live ${compact(graph.totals.publishRate)} msg/s`
    ]
    $('counts').textContent = parts.slice(0,-1).join(' · ')
    const live = parts.at(-1)!.startsWith('Live ')
    statusEl.replaceChildren()
    if (live) {
      const label = document.createElement('span'); label.className = 'live-label'; label.textContent = 'Live'
      statusEl.append(label, ` · ${compact(graph.totals.publishRate)} msg/s`)
    } else statusEl.textContent = parts.at(-1)!
    statusEl.classList.toggle('live', !paused && graph.ratesMode !== 'none' && !error)
    statusEl.title = `Last update ${new Date(graph.ts).toLocaleTimeString()} · Every ${seconds}s · ${compact(graph.totals.publishRate)} in / ${compact(graph.totals.deliverRate)} out msg/s · rates_mode ${graph.ratesMode} · ${graph.exact ? 'exact' : 'estimated'} · ${graph.requests} req${source.demo ? ' · demo data' : ''}`
  }

  function nodeLines(n: FlowNode): string[] {
    if (n.group) return [
      `${n.group.count} queues · ${(n.depth ?? 0).toLocaleString()} messages`,
      `in ${compact(n.rateIn ?? 0)} · out ${compact(n.rateOut ?? 0)} msg/s`,
      'Deepest queues:',
      ...n.group.members.slice(0, 5).map(m => `${m.name} · ${m.depth.toLocaleString()} messages`)
    ]
    const lines = [`${KIND_TITLE[n.kind].replace(/s$/, '')}${n.dlq ? ' · dead-letter queue' : ''}${n.sub ? ` · ${n.sub}` : ''}`]
    if (n.kind === 'producer') lines.push(`publishes ${compact(n.rateOut ?? 0)} msg/s`)
    else if (n.kind === 'consumer') lines.push(`receives ${compact(n.rateOut ?? 0)} msg/s`)
    else lines.push(`in ${compact(n.rateIn ?? 0)} · out ${compact(n.rateOut ?? 0)} msg/s`)
    if (n.depth !== undefined) lines.push(`${n.depth.toLocaleString()} messages`)
    if (onOpenQueue && n.kind === 'queue') lines.push('Click to open · right-click for flow actions')
    if (n.kind === 'queue' && n.consumers !== undefined) lines.push(`${n.consumers} consumer${n.consumers === 1 ? '' : 's'}`)
    if ((n.kind === 'producer' || n.kind === 'consumer') && n.consumers) lines.push(`${n.consumers} connection${n.consumers === 1 ? '' : 's'}`)
    return lines
  }
  const nameOf = (id: string) => nodes.get(id)?.label ?? graph?.nodes.find(n => n.id === id)?.label ?? id
  function edgeLines(e: FlowEdge): string[] {
    const kind = e.kind === 'deadletter' ? 'dead letters' : e.kind === 'publish' ? 'publishes' : e.kind === 'route' ? 'routes' : 'delivers'
    return [`${kind} ${compact(e.rate)} msg/s${e.estimated ? ' (estimated)' : ''}`]
  }

  function showTooltip(x: number, y: number) {
    let title = '', lines: string[] = []
    if (hover?.node) { const n = nodes.get(hover.node); if (n) { title = n.label; lines = nodeLines(n) } }
    else if (hover?.edge) { const g = geoms.find(g => g.key === hover!.edge); if (g) { title = `${nameOf(g.edge.from)} → ${nameOf(g.edge.to)}`; lines = edgeLines(g.edge) } }
    if (!title) { tooltip.hidden = true; return }
    const head = document.createElement('strong')
    head.textContent = title
    tooltip.replaceChildren(head, ...lines.map(l => { const d = document.createElement('div'); d.textContent = l; return d }))
    tooltip.hidden = false
    const box = stage.getBoundingClientRect()
    const tw = tooltip.offsetWidth, th = tooltip.offsetHeight
    tooltip.style.left = `${Math.min(window.innerWidth - tw - 6, Math.max(6, box.left + x + 12))}px`
    tooltip.style.top = `${Math.min(window.innerHeight - th - 6, Math.max(6, box.top + y - stage.scrollTop + 14))}px`
  }

  function renderDetails() {
    if (!graph || !selected) { details.hidden = true; details.replaceChildren(); return }
    const parts: HTMLElement[] = []
    const add = (tag: keyof HTMLElementTagNameMap, cls: string, text: string) => { const n = document.createElement(tag); n.className = cls; n.textContent = text; parts.push(n); return n }
    let target: TapTarget | null = null
    if (selected.node) {
      const n = nodes.get(selected.node)
      if (!n) { details.hidden = true; return }
      add('h2', 'selected-heading', 'Selected')
      if (n.group) {
        const row = document.createElement('div')
        row.className = 'selected-row'
        const body = document.createElement('div')
        const title = document.createElement('div')
        title.className = 'd-title'; title.textContent = n.label
        const count = document.createElement('span'); count.className = 'count-chip'; count.textContent = `${n.group.count} queues`; title.append(count)
        const line = document.createElement('div'); line.className = 'd-line'
        line.textContent = `${(n.depth ?? 0).toLocaleString()} messages · ${compact(n.rateIn ?? 0)}/s in · ${compact(n.rateOut ?? 0)}/s out · ${n.consumers ?? 0} consumer${n.consumers === 1 ? '' : 's'}`
        body.append(title, line)
        const button = document.createElement('button'); button.type = 'button'; button.className = 'btn'
        button.textContent = n.group.members.some(m => m.shown) ? 'Collapse' : 'Expand'
        button.onclick = () => toggleGroup(n.id)
        row.append(body, button); details.replaceChildren(...parts, row); details.hidden = false; return
      }
      add('div', 'd-title', n.label)
      for (const l of nodeLines(n)) add('div', 'd-line', l)
      const touching = (layout?.edges ?? []).map(g => g.edge).filter(e => e.from === n.id || e.to === n.id).sort((a, b) => b.rate - a.rate).slice(0, 6)
      for (const e of touching) add('div', 'd-edge', `${e.from === n.id ? '→' : '←'} ${nameOf(e.from === n.id ? e.to : e.from)} · ${compact(e.rate)}/s${e.kind === 'deadletter' ? ' · dead letters' : ''}`)
      target = tapTargetOf(graph, { node: n.id })
    } else if (selected.edge) {
      const g = layout?.edges.find(g => g.key === selected!.edge)
      if (!g) { details.hidden = true; return }
      add('div', 'd-title', `${nameOf(g.edge.from)} → ${nameOf(g.edge.to)}`)
      for (const l of edgeLines(g.edge)) add('div', 'd-line', l)
      target = tapTargetOf(graph, { edge: g.edge })
    }
    const actions = document.createElement('div')
    actions.className = 'd-actions'
    if (target) {
      const t = target
      const b = document.createElement('button')
      b.type = 'button'; b.className = 'btn primary'; b.textContent = 'Tap messages'
      b.title = 'Copy messages on this path into a live feed (a temporary queue; nothing is consumed)'
      b.onclick = () => openTap(t)
      actions.append(b)
    }
    const clear = document.createElement('button')
    clear.type = 'button'; clear.className = 'btn'; clear.textContent = 'Clear selection'
    clear.onclick = () => { selected = null; renderDetails(); if (hideIdle.checked) rebuild(); else wake() }
    actions.append(clear)
    parts.push(actions)
    details.replaceChildren(...parts)
    details.hidden = false
  }

  function openTap(target: TapTarget) {
    tap?.close()
    tap = new TapFeed(tapRoot, source, target, () => { tap = null; root.classList.remove('tapping') })
    root.classList.add('tapping')
    tap.setVisible(visible)
  }

  // --- input ----------------------------------------------------------------

  const pointer = (ev: MouseEvent) => {
    const r = canvas.getBoundingClientRect()
    return { x: ev.clientX - r.left, y: ev.clientY - r.top }
  }
  function pick(x: number, y: number): Ref | null {
    const b = hitNode(boxes.values(), x, y)
    if (b) return { node: b.id }
    const g = hitEdge(geoms, x, y, 6)
    return g ? { edge: g.key } : null
  }
  canvas.addEventListener('mousemove', ev => {
    const { x, y } = pointer(ev)
    const next = pick(x, y)
    const changed = next?.node !== hover?.node || next?.edge !== hover?.edge
    hover = next
    canvas.style.cursor = next ? 'pointer' : 'default'
    showTooltip(x, y)
    if (changed && paused) paint()
  })
  canvas.addEventListener('mouseleave', () => { hover = null; tooltip.hidden = true; if (paused) paint() })
  canvas.addEventListener('click', ev => {
    const { x, y } = pointer(ev)
    const hit = pick(x, y)
    const group = hit?.node ? nodes.get(hit.node)?.group : undefined
    if (group && hit?.node) {
      selected = { node: hit.node }
      toggleGroup(hit.node)
      return
    }
    const n = hit?.node ? nodes.get(hit.node) : undefined
    if (n?.kind === 'queue' && n.name !== undefined && n.vhost !== undefined && onOpenQueue) {
      onOpenQueue({ kind: 'queue', name: n.name, vhost: n.vhost })
      return
    }
    const same = hit && (hit.node ? hit.node === selected?.node : hit.edge === selected?.edge)
    selected = same ? null : hit
    renderDetails()
    if (hideIdle.checked) rebuild(); else if (paused) paint()
  })
  function toggleGroup(id: string) {
    const open = prefs.expand.includes(id) || prefs.expand.includes(id + '*')
    prefs.expand = prefs.expand.filter(key => key !== id && key !== id + '*')
    if (!open) prefs.expand.push(id)
    savePrefs(prefs)
    tooltip.hidden = true; hover = null
    void tick(true)
  }
  canvas.addEventListener('contextmenu', ev => {
    const {x,y} = pointer(ev)
    const hit = pick(x,y)
    if (!hit) return
    ev.preventDefault()
    selected = hit
    renderDetails()
    wake()
  })
  const onKey = (ev: KeyboardEvent) => {
    if (ev.key !== 'Escape' || !root.isConnected) return
    if (tap) tap.close()
    else if (selected) { selected = null; renderDetails(); if (paused) paint() }
  }
  window.addEventListener('keydown', onKey)
  hideIdle.addEventListener('change', () => { prefs.hideIdle = hideIdle.checked; savePrefs(prefs); order = null; rebuild() })
  function expandAll() {
    prefs.expand = graph?.nodes.filter(n => n.group).map(n => n.id) ?? []
    savePrefs(prefs)
    void tick(true)
  }
  function collapseAll() {
    prefs.expand = []
    savePrefs(prefs)
    void tick(true)
  }
  function changeGrouping(value: Prefs['groupBy']) {
    if (prefs.groupBy === value) return
    prefs.groupBy = value
    savePrefs(prefs)
    order = null
    renderChrome()
    void tick(true)
  }
  vhostSelect.addEventListener('change', () => {
    prefs.vhost = vhostSelect.value; savePrefs(prefs)
    graph = null; order = null; selected = null; boxes.clear(); layout = null; geoms = []
    renderDetails(); renderChrome(); paint()
    clearTimeout(timer); void tick()
  })
  pauseButton.addEventListener('click', () => {
    paused = !paused
    pauseButton.textContent = paused ? 'Resume' : 'Pause'
    pauseButton.setAttribute('aria-pressed', String(paused))
    renderChrome()
    if (paused) { clearTimeout(timer); cancelAnimationFrame(raf); raf = 0 }
    else { void tick(); wake() }
  })
  const repaint = () => { palette = readPalette(root); wake(); if (paused) paint() }
  const themes = new MutationObserver(repaint)
  themes.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'style'] })
  const themeEvents = source.demo ? null : window.orca.on('theme', repaint)

  let settingsEvents: { dispose(): void } | null = null
  onStop(() => {
    clearTimeout(timer); cancelAnimationFrame(raf); raf = 0; visible = false; paused = true
    tap?.close()
    document.removeEventListener('visibilitychange', updateVisibility)
    window.removeEventListener('pagehide', leave)
    window.removeEventListener('keydown', onKey)
    resizes.disconnect(); themes.disconnect(); themeEvents?.dispose(); settingsEvents?.dispose()
  })

  // --- start ----------------------------------------------------------------

  const settings = await source.settings()
  if (closed()) return
  seconds = settings.flowSeconds
  warnAt = settings.warnAt; dangerAt = settings.dangerAt
  settingsEvents = source.onSettings(async () => { const next = await source.settings(); seconds = next.flowSeconds; warnAt = next.warnAt; dangerAt = next.dangerAt; renderChrome(); schedule(); wake() })
  const vhosts = await source.vhosts().catch(() => [] as string[])
  if (closed()) return
  const options: [string, string][] = [['', settings.vhost ? `${settings.vhost} (setting)` : 'All vhosts'], ...vhosts.filter(v => v !== settings.vhost).map(v => [v, v] as [string, string])]
  vhostSelect.replaceChildren(...options.map(([value, label]) => { const o = document.createElement('option'); o.value = value; o.textContent = label; return o }))
  vhostSelect.value = options.some(o => o[0] === prefs.vhost) ? prefs.vhost : ''
  renderChrome()
  visible = document.visibilityState === 'visible'
  void tick()
}

function summary(nodes: FlowNode[], edges: FlowEdge[]): string {
  const busiest = [...edges].sort((a, b) => b.rate - a.rate).slice(0, 3)
  const name = (id: string) => nodes.find(n => n.id === id)?.label ?? id
  const flows = busiest.filter(e => e.rate > 0).map(e => `${name(e.from)} to ${name(e.to)} ${compact(e.rate)} messages per second`)
  return `Live message flow: ${nodes.length} nodes, ${edges.length} edges.${flows.length ? ' Busiest: ' + flows.join('; ') + '.' : ''}`
}
