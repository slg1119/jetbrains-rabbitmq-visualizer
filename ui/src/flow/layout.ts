// Pure layout and particle simulation for the live flow view: columns by kind, sticky order inside
// each column (new nodes slot in next to their neighbours, nothing jumps), bezier edges sampled for
// constant-speed particles and hit tests. No DOM: tests run it directly.
import type { FlowEdge, FlowGraph, FlowNode, FlowNodeKind } from '../flow-model'

export const KINDS: readonly FlowNodeKind[] = ['producer', 'exchange', 'queue', 'consumer']
export const KIND_TITLE: Record<FlowNodeKind, string> = { producer: 'Producers', exchange: 'Exchanges', queue: 'Queues', consumer: 'Consumers' }

/** Particle speed along any edge, px/s: constant, so only density tells busy from quiet. */
export const PARTICLE_SPEED = 70
/** Particles on screen at once, all edges together. */
export const MAX_PARTICLES = 600
const SAMPLES = 24
const HEADER = 26
const PAD = 8
const ROW_GAP = 6

export type Box = { id: string; kind: FlowNodeKind; x: number; y: number; w: number; h: number }
export type ShowAllRow = { groupId: string; label: string; x: number; y: number; w: number; h: number }
export type EdgeGeom = {
  key: string
  edge: FlowEdge
  /** Sampled polyline from source port to target port. */
  pts: [number, number][]
  /** Cumulative length at each sample. */
  cum: number[]
  length: number
}
export type Order = Record<FlowNodeKind, string[]>
export type Layout = {
  width: number
  height: number
  boxes: Map<string, Box>
  showAllRows: ShowAllRow[]
  edges: EdgeGeom[]
  order: Order
  /** Column x and title, for headers (only columns that have nodes). */
  columns: { kind: FlowNodeKind; x: number; w: number; count: number }[]
  /** Nodes tall enough for a second line. */
  twoLine: boolean
}

export const edgeKey = (e: Pick<FlowEdge, 'from' | 'to' | 'kind'>) => `${e.from}>${e.to}>${e.kind}`
const isMore = (id: string) => id.startsWith('more:')

/** Particles per 100 px of edge for a rate: ∝ log10(1 + rate), a trickle for any non-zero rate. */
export function particleDensity(rate: number): number {
  if (!(rate > 0.005)) return 0
  return Math.max(0.22, 0.9 * Math.log10(1 + rate))
}

/** Stroke width for a rate: 1 px idle up to 4.5 px at 10k msg/s. */
export function edgeWidth(rate: number): number {
  return rate > 0 ? Math.min(4.5, 1.2 + 0.85 * Math.log10(1 + rate)) : 1
}

/** Queue nodes grow with depth: up to +14 px at 100k messages. */
export function depthGrowth(depth: number | undefined): number {
  return depth && depth > 0 ? Math.min(14, 2.8 * Math.log10(1 + depth)) : 0
}

/** A node with no rate, no depth and no busy edge. */
export function isIdle(node: FlowNode, busy: ReadonlySet<string>): boolean {
  return !(node.rateIn ?? 0) && !(node.rateOut ?? 0) && !(node.depth ?? 0) && !busy.has(node.id)
}

/** What is drawn: everything, or (hide idle) busy nodes and edges plus the selected node. */
export function visibleGraph(graph: Pick<FlowGraph, 'nodes' | 'edges'>, hideIdle: boolean, keep?: string | null): { nodes: FlowNode[]; edges: FlowEdge[] } {
  if (!hideIdle) return { nodes: graph.nodes, edges: graph.edges }
  const busy = new Set<string>()
  for (const e of graph.edges) if (e.rate > 0) { busy.add(e.from); busy.add(e.to) }
  const visible = new Set(graph.nodes.filter(n => n.id === keep || !isIdle(n, busy)).map(n => n.id))
  for (const n of graph.nodes) if (n.groupId && visible.has(n.id)) visible.add(n.groupId)
  const nodes = graph.nodes.filter(n => visible.has(n.id))
  const ids = new Set(nodes.map(n => n.id))
  return { nodes, edges: graph.edges.filter(e => e.rate > 0 && ids.has(e.from) && ids.has(e.to)) }
}

/**
 * Order inside each column. With a previous order, kept nodes keep their places and new ones are
 * inserted at the mean position of their neighbours in the other columns; without one (or when
 * most of a column is new), columns are sorted by the barycentre of their neighbours to the left,
 * busiest first. "+N more" nodes stay last.
 */
export function orderColumns(nodes: readonly FlowNode[], edges: readonly FlowEdge[], previous?: Order | null): Order {
  const kindOf = new Map(nodes.map(n => [n.id, n.kind]))
  const neighbours = new Map<string, { id: string; w: number }[]>()
  for (const e of edges) {
    const w = 1 + Math.log10(1 + e.rate)
    for (const [a, b] of [[e.from, e.to], [e.to, e.from]]) {
      const list = neighbours.get(a) ?? []
      list.push({ id: b, w })
      neighbours.set(a, list)
    }
  }
  const rate = (n: FlowNode) => (n.rateIn ?? 0) + (n.rateOut ?? 0) + (n.depth ? 1e-3 : 0)
  const out: Order = { producer: [], exchange: [], queue: [], consumer: [] }
  const position = new Map<string, number>() // id → fraction 0..1 within its column
  const centre = (id: string, k: FlowNodeKind, leftOnly: boolean) => {
    let sum = 0, weight = 0
    for (const nb of neighbours.get(id) ?? []) {
      const nk = kindOf.get(nb.id)
      if (!nk || nk === k || !position.has(nb.id)) continue
      if (leftOnly && KINDS.indexOf(nk) > KINDS.indexOf(k)) continue
      sum += position.get(nb.id)! * nb.w; weight += nb.w
    }
    return weight ? sum / weight : null
  }
  const place = (k: FlowNodeKind, ids: string[]) => {
    out[k] = ids
    ids.forEach((id, i) => position.set(id, ids.length > 1 ? i / (ids.length - 1) : 0.5))
  }
  const byRate = (a: FlowNode, b: FlowNode) => rate(b) - rate(a) || (a.id < b.id ? -1 : 1)
  for (const k of KINDS) {
    const present = nodes.filter(n => n.kind === k)
    if (k === 'queue' && present.some(n => n.group)) {
      // The model already ranks headers and keeps their members adjacent.
      place(k, present.map(n => n.id))
      continue
    }
    const regular = present.filter(n => !isMore(n.id))
    const ids = new Set(regular.map(n => n.id))
    const more = present.filter(n => isMore(n.id)).map(n => n.id)
    const prev = (previous?.[k] ?? []).filter(id => ids.has(id))
    if (prev.length && prev.length >= regular.length / 2) {
      const list = [...prev]
      for (const n of regular.filter(n => !prev.includes(n.id)).sort(byRate)) {
        const c = centre(n.id, k, false)
        const at = c === null ? list.length : Math.round(c * list.length)
        list.splice(Math.max(0, Math.min(list.length, at)), 0, n.id)
      }
      place(k, [...list, ...more])
    } else {
      const scored = regular.map(n => ({ n, c: centre(n.id, k, true) }))
      scored.sort((a, b) => {
        if (a.c !== null && b.c !== null && a.c !== b.c) return a.c - b.c
        if (a.c === null && b.c !== null) return 1
        if (b.c === null && a.c !== null) return -1
        return byRate(a.n, b.n)
      })
      place(k, [...scored.map(s => s.n.id), ...more])
    }
  }
  return out
}

/** Places every node and samples every edge for a canvas `width` px wide. */
export function computeLayout(nodes: readonly FlowNode[], edges: readonly FlowEdge[], width: number, previous?: Order | null, expand: readonly string[] = []): Layout {
  const order = orderColumns(nodes, edges, previous)
  const kinds = KINDS.filter(k => order[k].length)
  const cols = Math.max(1, kinds.length)
  const colW = Math.max(60, (width - PAD * 2) / cols)
  const gap = Math.max(22, Math.min(80, colW * 0.32))
  const w = Math.max(44, cols === 1 ? Math.min(colW, 260) : colW - gap * (cols - 1) / cols)
  const twoLine = w >= 96
  const baseH = twoLine ? 30 : 20
  const byId = new Map(nodes.map(n => [n.id, n]))
  const boxes = new Map<string, Box>()
  const showAllRows: ShowAllRow[] = []
  let content = 0
  const columns: Layout['columns'] = []
  // Columns spread so the first starts at PAD and the last ends at width - PAD.
  const step = cols > 1 ? (width - PAD * 2 - w) / (cols - 1) : 0
  kinds.forEach((k, ci) => {
    const x = cols > 1 ? PAD + ci * step : (width - w) / 2
    columns.push({ kind: k, x, w, count: order[k].length })
    let y = HEADER
    const ids = order[k]
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i], node = byId.get(id)!
      const h = k === 'queue' ? 30 : baseH + depthGrowth(node.depth)
      const indent = node.groupId ? Math.min(14, w / 4) : 0
      boxes.set(id, { id, kind: k, x: x + indent, y, w: w - indent, h })
      y += h + ROW_GAP
      const groupId = node.groupId ?? (node.group ? id : undefined)
      if (groupId && byId.get(ids[i + 1])?.groupId !== groupId) {
        const group = byId.get(groupId)?.group
        if (group && (expand.includes(groupId) || expand.includes(groupId + '*'))) {
          const remaining = group.count - group.members.filter(m => m.shown).length
          if (remaining > 0) {
            const inset = Math.min(14, w / 4)
            showAllRows.push({ groupId, label: `+${remaining} more in ${group.prefix}.* · show all`, x: x + inset, y, w: w - inset, h: 22 })
            y += 22 + ROW_GAP
          }
        }
      }
    }
    content = Math.max(content, y - HEADER - ROW_GAP)
  })
  const geoms: EdgeGeom[] = []
  for (const e of edges) {
    const a = boxes.get(e.from), b = boxes.get(e.to)
    if (a && b) geoms.push(edgeGeometry(e, a, b))
  }
  return { width, height: HEADER + content + PAD * 3, boxes, showAllRows, edges: geoms, order, columns, twoLine }
}

/** Forward edges leave a right side for a left side; same-column and backward edges bow outwards. */
export function edgeGeometry(edge: FlowEdge, a: Box, b: Box): EdgeGeom {
  const ay = a.y + a.h / 2, by = b.y + b.h / 2
  let p0: [number, number], p1: [number, number], p2: [number, number], p3: [number, number]
  if (a.kind !== b.kind && b.x > a.x + a.w / 2) { // forward
    p0 = [a.x + a.w, ay]; p3 = [b.x, by]
    const dx = Math.max(16, (p3[0] - p0[0]) * 0.5)
    p1 = [p0[0] + dx, ay]; p2 = [p3[0] - dx, by]
  } else if (a.kind === b.kind) { // same column: loop out to the right
    p0 = [a.x + a.w, ay]; p3 = [b.x + b.w, by]
    const bulge = 18 + Math.min(40, Math.abs(by - ay) * 0.25)
    p1 = [p0[0] + bulge, ay]; p2 = [p3[0] + bulge, by]
  } else { // backward (queue → its dead-letter exchange): leave left, arrive right, bow downwards
    p0 = [a.x, ay]; p3 = [b.x + b.w, by]
    const dx = Math.max(16, (p0[0] - p3[0]) * 0.45)
    const drop = 22
    p1 = [p0[0] - dx, ay + drop]; p2 = [p3[0] + dx, by + drop]
  }
  const pts: [number, number][] = []
  const cum: number[] = []
  let length = 0
  for (let i = 0; i <= SAMPLES; i++) {
    const t = i / SAMPLES, u = 1 - t
    const x = u * u * u * p0[0] + 3 * u * u * t * p1[0] + 3 * u * t * t * p2[0] + t * t * t * p3[0]
    const y = u * u * u * p0[1] + 3 * u * u * t * p1[1] + 3 * u * t * t * p2[1] + t * t * t * p3[1]
    if (i) length += Math.hypot(x - pts[i - 1][0], y - pts[i - 1][1])
    pts.push([x, y]); cum.push(length)
  }
  return { key: edgeKey(edge), edge, pts, cum, length }
}

/** The point `s` px along an edge (clamped). */
export function pointAt(g: EdgeGeom, s: number): [number, number] {
  if (s <= 0) return g.pts[0]
  if (s >= g.length) return g.pts[g.pts.length - 1]
  let lo = 0, hi = g.cum.length - 1
  while (hi - lo > 1) { const mid = (lo + hi) >> 1; if (g.cum[mid] < s) lo = mid; else hi = mid }
  const span = g.cum[hi] - g.cum[lo] || 1
  const f = (s - g.cum[lo]) / span
  return [g.pts[lo][0] + (g.pts[hi][0] - g.pts[lo][0]) * f, g.pts[lo][1] + (g.pts[hi][1] - g.pts[lo][1]) * f]
}

export function hitShowAll(rows: readonly ShowAllRow[], x: number, y: number): ShowAllRow | null {
  return rows.find(b => x >= b.x && x <= b.x + b.w && y >= b.y && y <= b.y + b.h) ?? null
}

export function hitNode(boxes: Iterable<Box>, x: number, y: number): Box | null {
  for (const b of boxes) if (x >= b.x && x <= b.x + b.w && y >= b.y && y <= b.y + b.h) return b
  return null
}

/** The edge nearest to (x, y) within `tolerance` px. */
export function hitEdge(edges: readonly EdgeGeom[], x: number, y: number, tolerance = 5): EdgeGeom | null {
  let best: EdgeGeom | null = null, bestD = tolerance
  for (const g of edges) {
    for (let i = 1; i < g.pts.length; i++) {
      const d = segmentDistance(x, y, g.pts[i - 1], g.pts[i])
      if (d < bestD) { bestD = d; best = g }
    }
  }
  return best
}

function segmentDistance(x: number, y: number, a: [number, number], b: [number, number]): number {
  const dx = b[0] - a[0], dy = b[1] - a[1]
  const len = dx * dx + dy * dy
  const t = len ? Math.max(0, Math.min(1, ((x - a[0]) * dx + (y - a[1]) * dy) / len)) : 0
  return Math.hypot(x - (a[0] + t * dx), y - (a[1] + t * dy))
}

/** Eases displayed values towards the latest tick (time constant `tau` seconds). */
export function ease(shown: number, target: number, dt: number, tau = 0.6): number {
  const next = shown + (target - shown) * (1 - Math.exp(-dt / tau))
  return Math.abs(next - target) < 0.001 ? target : next
}

/**
 * Particles travelling along edges at PARTICLE_SPEED. Each edge spawns them at a rate that keeps its
 * density at particleDensity(rate); when every edge together would pass the cap, all densities
 * shrink by the same factor. A newly busy edge starts filled, so it never streams in from empty.
 */
export class ParticleField {
  private lanes = new Map<string, { s: number[]; acc: number }>()
  count = 0
  private random: () => number
  constructor(random: () => number = Math.random) { this.random = random }

  step(dt: number, edges: readonly { key: string; length: number; rate: number }[], cap = MAX_PARTICLES): void {
    // Each busy lane may hold two particles more than its density (rounding at both ends).
    let flowing = 0, busy = 0
    for (const e of edges) { const d = particleDensity(e.rate); if (d > 0) { flowing += d * e.length / 100; busy++ } }
    const room = Math.max(0, cap - 2 * busy)
    const scale = flowing > room ? room / flowing : 1
    const live = new Set<string>()
    let count = 0
    const move = PARTICLE_SPEED * dt
    for (const e of edges) {
      live.add(e.key)
      const density = particleDensity(e.rate) * scale
      let lane = this.lanes.get(e.key)
      if (!lane) { lane = { s: [], acc: this.random() }; this.lanes.set(e.key, lane) }
      if (density <= 0) { lane.s = []; continue }
      const spacing = 100 / density
      if (!lane.s.length) for (let s = this.random() * spacing; s < e.length; s += spacing) lane.s.push(s)
      else {
        for (let i = 0; i < lane.s.length; i++) lane.s[i] += move
        lane.s = lane.s.filter(s => s < e.length)
        lane.acc += move / spacing
        while (lane.acc >= 1) { lane.acc -= 1; lane.s.push(lane.acc * spacing) }
      }
      // Over the cap after a resize or a burst: drop the oldest first.
      const max = Math.ceil(e.length / spacing) + 1
      if (lane.s.length > max) lane.s.sort((a, b) => a - b).splice(0, lane.s.length - max)
      count += lane.s.length
    }
    for (const key of [...this.lanes.keys()]) if (!live.has(key)) this.lanes.delete(key)
    this.count = count
  }

  /** Positions (px along) on one edge. */
  on(key: string): readonly number[] {
    return this.lanes.get(key)?.s ?? []
  }

  clear(): void { this.lanes.clear(); this.count = 0 }
}

/** "1.2k", "38", "0.4": msg/s and depths in a few characters. */
export function compact(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return '0'
  if (n < 1) return n.toFixed(n < 0.1 ? 2 : 1).replace(/0+$/, '').replace(/\.$/, '')
  if (n < 10) return n.toFixed(1).replace(/\.0$/, '')
  if (n < 1000) return String(Math.round(n))
  if (n < 1e6) return (n / 1000).toFixed(n < 10_000 ? 1 : 0).replace(/\.0$/, '') + 'k'
  return (n / 1e6).toFixed(1).replace(/\.0$/, '') + 'M'
}
