// Canvas drawing for the live flow view: column headers, edges (width by rate, dead letters dashed
// red), particles, then nodes (queues grow and glow with depth, loaded DLQs pulse). Colours come
// from the frame's CSS variables, so Orca's light and dark themes both work.
import type { FlowNode } from '../flow-model'
import { KIND_TITLE, compact, pointAt, wrapLabel, type Box, type EdgeGeom, type Layout } from './layout'

export type Palette = {
  bg: string
  fg: string
  muted: string
  border: string
  surface: string
  accent: string
  warn: string
  danger: string
  depthStart: string
  depthEnd: string
}

/** Resolve host tokens to concrete canvas colours, using flow CSS for standalone fallbacks. */
export function readPalette(root: HTMLElement): Palette {
  const probe = document.createElement('span')
  probe.style.display = 'none'
  root.append(probe)
  const read = (_name: string, fallback: string) => {
    probe.style.color = `var(--flow-${fallback})`
    return getComputedStyle(probe).color
  }
  const palette = {
    bg: read('background', 'bg'), fg: read('foreground', 'fg'),
    muted: read('muted-foreground', 'muted'), border: read('border', 'border'),
    surface: read('card', 'surface'), accent: read('primary', 'accent'),
    warn: read('warning', 'warn'), danger: read('destructive', 'danger'), depthStart: read('', 'depth-start'), depthEnd: read('', 'depth-end')
  }
  probe.remove()
  return palette
}

export type Scene = {
  layout: Layout
  /** Animated boxes (positions ease towards the layout's). */
  boxes: Map<string, Box>
  nodes: Map<string, FlowNode>
  /** Displayed (eased) rate per edge key. */
  rates: Map<string, number>
  palette: Palette
  time: number
  expand?: readonly string[]
  warnAt?: number
  dangerAt?: number
  hover: { node?: string; edge?: string } | null
  selected: { node?: string; edge?: string } | null
}

/** rgb()/rgba()/#hex → rgba() with a new alpha. */
export function withAlpha(color: string, alpha: number): string {
  const m = color.match(/rgba?\(\s*([\d.]+)[,\s]+([\d.]+)[,\s]+([\d.]+)/)
  if (m) return `rgba(${m[1]}, ${m[2]}, ${m[3]}, ${alpha})`
  const hex = color.trim().match(/^#([0-9a-f]{3}|[0-9a-f]{6})$/i)
  if (hex) {
    const h = hex[1].length === 3 ? hex[1].split('').map(c => c + c).join('') : hex[1]
    return `rgba(${parseInt(h.slice(0, 2), 16)}, ${parseInt(h.slice(2, 4), 16)}, ${parseInt(h.slice(4, 6), 16)}, ${alpha})`
  }
  return color
}

export const FONT = 'system-ui, sans-serif'

function fit(ctx: CanvasRenderingContext2D, text: string, max: number): string {
  if (max <= 4) return ''
  if (ctx.measureText(text).width <= max) return text
  let lo = 0, hi = text.length
  while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (ctx.measureText(text.slice(0, mid) + '…').width <= max) lo = mid; else hi = mid - 1 }
  return lo ? text.slice(0, lo) + '…' : ''
}

function roundRect(ctx: CanvasRenderingContext2D, x: number, y: number, w: number, h: number, r: number) {
  ctx.beginPath()
  ctx.moveTo(x + r, y)
  ctx.arcTo(x + w, y, x + w, y + h, r)
  ctx.arcTo(x + w, y + h, x, y + h, r)
  ctx.arcTo(x, y + h, x, y, r)
  ctx.arcTo(x, y, x + w, y, r)
  ctx.closePath()
}

export function draw(ctx: CanvasRenderingContext2D, scene: Scene, width: number, height: number): void {
  const { palette: p, layout } = scene
  ctx.clearRect(0, 0, width, height)

  // Column headers.
  ctx.font = `400 10.5px ${FONT}`
  ctx.textBaseline = 'middle'
  ctx.fillStyle = p.muted
  for (const c of layout.columns) {
    const title = KIND_TITLE[c.kind]
    ctx.textAlign = c.kind === "consumer" ? "right" : "left"
    ctx.fillText(title, c.kind === "consumer" ? c.x + c.w : c.x, 7)
    ctx.textAlign = "left"
  }

  const boxes = scene.boxes
  const geoms = layout.edges
  const focus = scene.selected?.node ?? scene.hover?.node ?? null
  const focusEdge = scene.selected?.edge ?? scene.hover?.edge ?? null
  const highlighted = new Set([...scene.nodes.values()].filter(n => n.id === focus || n.groupId === focus || n.tone === 'warning').map(n => n.id))
  const upstream = new Set(geoms.filter(g => highlighted.has(g.edge.to) && g.edge.kind === 'route').map(g => g.edge.from))
  const litEdge = (g: EdgeGeom) => {
    const a = scene.nodes.get(g.edge.from), b = scene.nodes.get(g.edge.to)
    return g.key === focusEdge || [a, b].some(n => n && highlighted.has(n.id)) || (g.edge.kind === 'publish' && upstream.has(g.edge.to))
  }
  ctx.lineCap = 'round'
  for (const g of geoms) {
    const rate = scene.rates.get(g.key) ?? g.edge.rate
    const lit = litEdge(g)
    ctx.strokeStyle = g.edge.kind === 'deadletter' ? p.danger : lit ? p.accent : p.border
    ctx.lineWidth = lit ? 1.6 : Math.min(1.25, .65 + rate / 40)
    ctx.setLineDash(g.edge.kind === 'deadletter' ? [3, 3] : [])
    ctx.beginPath()
    ctx.moveTo(g.pts[0][0], g.pts[0][1])
    for (const pt of g.pts.slice(1)) ctx.lineTo(...pt)
    ctx.stroke()
    if (rate >= 1) {
      const [x, y] = pointAt(g, g.length * (.3 + .4 * ((scene.time / 2 + geoms.indexOf(g) * .37) % 1)))
      ctx.fillStyle = g.edge.kind === 'deadletter' ? p.danger : p.accent
      ctx.beginPath(); ctx.arc(x, y, rate > 10 ? 1.6 : 1.2, 0, Math.PI * 2); ctx.fill()
    }
  }
  ctx.setLineDash([])
  // Nodes.
  for (const [id, b] of boxes) {
    const n = scene.nodes.get(id)
    if (!n) continue
    if (n.group) drawGroup(ctx, scene, n, b, id === focus || id === scene.hover?.node)
    else drawNode(ctx, scene, n, b, id === focus || id === scene.hover?.node, id === scene.selected?.node, layout.twoLine)
  }
}

function toneColor(p: Palette, tone: FlowNode['tone']): string | null {
  return tone === 'danger' ? p.danger : tone === 'warning' ? p.warn : null
}

function drawGroup(ctx: CanvasRenderingContext2D, scene: Scene, n: FlowNode, b: Box, hot: boolean) {
  const p = scene.palette, group = n.group!
  const warn = n.tone === 'warning'
  const expanded = group.members.some(m => m.shown)
  roundRect(ctx, b.x, b.y, b.w, b.h, 7)
  ctx.fillStyle = p.surface; ctx.fill()
  ctx.strokeStyle = hot ? p.fg : warn ? p.warn : p.border; ctx.lineWidth = 1; ctx.stroke()
  const left = b.x + 22, right = b.x + b.w - 9
  ctx.strokeStyle = p.muted; ctx.lineWidth = 1.3
  ctx.beginPath()
  if (expanded) { ctx.moveTo(b.x + 8, b.y + 12); ctx.lineTo(b.x + 11.5, b.y + 15.5); ctx.lineTo(b.x + 15, b.y + 12) }
  else { ctx.moveTo(b.x + 9.5, b.y + 9.5); ctx.lineTo(b.x + 13, b.y + 13); ctx.lineTo(b.x + 9.5, b.y + 16.5) }
  ctx.stroke()
  const value = (n.depth ?? 0).toLocaleString()
  ctx.font = `600 11.5px ${FONT}`
  const vw = ctx.measureText(value).width
  ctx.textAlign = 'right'; ctx.fillStyle = warn ? p.warn : n.depth ? p.fg : p.muted
  ctx.fillText(value, right, b.y + 13)
  ctx.textAlign = 'left'
  const count = String(group.count)
  const label = fit(ctx, n.label, right - left - vw - 20)
  ctx.fillStyle = p.fg; ctx.fillText(label, left, b.y + 13)
  const lw = ctx.measureText(label).width
  ctx.font = `400 10.5px ${FONT}`; ctx.fillStyle = p.muted
  ctx.fillText(count, left + lw + 4, b.y + 13)
  const cells = Math.min(group.members.length, Math.max(1, Math.floor((right-left) / 3)))
  const slot = (right-left) / cells
  const max = Math.max(1, ...group.members.map(m => m.depth))
  const gradient = ctx.createLinearGradient(left, 0, right, 0)
  gradient.addColorStop(0, p.depthStart); gradient.addColorStop(1, p.depthEnd)
  for (let i = 0; i < cells; i++) {
    const members = group.members.slice(Math.floor(i * group.members.length / cells), Math.floor((i + 1) * group.members.length / cells))
    const depth = Math.max(0, ...members.map(m => m.depth))
    const dead = members.some(m => m.dlq && m.depth > 0)
    const t = Math.sqrt(depth / max)
    roundRect(ctx, left + slot*i, b.y + 25, Math.max(1, slot-1.5), 3, 1.5)
    ctx.fillStyle = p.border; ctx.fill()
    if (depth) {
      roundRect(ctx, left + slot*i, b.y + 25, Math.max(1, (slot-1.5)*t), 3, 1.5)
      ctx.fillStyle = dead || members.some(m => m.tone === 'danger') ? p.danger : members.some(m => m.tone === 'warning') ? p.warn : gradient
      ctx.fill()
    }
  }
}

function drawNode(ctx: CanvasRenderingContext2D, scene: Scene, n: FlowNode, b: Box, hot: boolean, selected: boolean, twoLine: boolean) {
  const p = scene.palette, depth = n.depth ?? 0
  const loadedDlq = n.dlq && depth > 0
  roundRect(ctx, b.x, b.y, b.w, b.h, n.groupId ? 6 : 7)
  ctx.fillStyle = p.surface; ctx.fill()
  ctx.strokeStyle = selected || hot ? p.fg : loadedDlq ? p.danger : n.tone === 'warning' ? p.warn : p.border; ctx.lineWidth = 1; ctx.stroke()
  const left = b.x + 8, right = b.x + b.w - 4
  ctx.font = `500 11px ${FONT}`
  ctx.fillStyle = loadedDlq ? p.danger : p.fg
  if (n.kind === 'queue') {
    const value = depth.toLocaleString()
    ctx.textAlign = 'right'; ctx.fillStyle = loadedDlq ? p.danger : n.tone === 'warning' ? p.warn : depth ? p.fg : p.muted
    ctx.fillText(value, right, b.y + b.h / 2)
    ctx.textAlign = 'left'
    const prefix = n.groupId ? scene.nodes.get(n.groupId)?.group?.prefix : undefined
    const label = prefix && n.label.startsWith(prefix) ? n.label.slice(prefix.length) : n.label
    ctx.fillStyle = loadedDlq ? p.danger : p.fg
    ctx.font = `400 11px ${FONT}`
    ctx.fillText(fit(ctx, label, right-left-ctx.measureText(value).width-7), left, b.y + b.h / 2)
    return
  }
  const room = right-left
  wrapLabel(n.label, room, text => ctx.measureText(text).width).forEach((line, index) => {
    ctx.fillText(line, left, b.y + 9 + index * 12)
  })
  ctx.font = `400 10px ${FONT}`; ctx.fillStyle = p.muted
  const sub = n.kind === 'producer' ? `${compact(n.rateOut ?? 0)}/s` : n.kind === 'consumer' ? `×${n.consumers ?? 0}` : n.sub ?? ''
  ctx.fillText(fit(ctx, sub, room), left, b.y + b.h - 7)
}
