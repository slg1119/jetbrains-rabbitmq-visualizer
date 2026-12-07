// Canvas drawing for the live flow view: column headers, edges (width by rate, dead letters dashed
// red), particles, then nodes (queues grow and glow with depth, loaded DLQs pulse). Colours come
// from the frame's CSS variables, so Orca's light and dark themes both work.
import type { FlowNode } from '../flow-model'
import { KIND_TITLE, compact, edgeWidth, pointAt, type Box, type EdgeGeom, type Layout, type ParticleField } from './layout'

export type Palette = {
  bg: string
  fg: string
  muted: string
  border: string
  surface: string
  accent: string
  warn: string
  danger: string
}

/** Resolve host tokens to concrete canvas colours, using flow CSS for standalone fallbacks. */
export function readPalette(root: HTMLElement): Palette {
  const probe = document.createElement('span')
  probe.style.display = 'none'
  root.append(probe)
  const read = (name: string, fallback: string) => {
    probe.style.color = `var(--orca-${name}, var(--flow-${fallback}))`
    return getComputedStyle(probe).color
  }
  const palette = {
    bg: read('background', 'bg'), fg: read('foreground', 'fg'),
    muted: read('muted-foreground', 'muted'), border: read('border', 'border'),
    surface: read('card', 'surface'), accent: read('primary', 'accent'),
    warn: read('warning', 'warn'), danger: read('destructive', 'danger')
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
  particles: ParticleField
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

const FONT = '-apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif'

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
  ctx.font = `400 10px ${FONT}`
  ctx.textBaseline = 'middle'
  ctx.fillStyle = p.muted
  for (const c of layout.columns) {
    const title = `${KIND_TITLE[c.kind]} ${c.count}`
    ctx.fillText(fit(ctx, title, c.w), c.x + 2, 12)
  }

  const boxes = scene.boxes
  const geoms = layout.edges
  const focus = scene.selected?.node ?? scene.hover?.node ?? null
  const focusEdge = scene.selected?.edge ?? scene.hover?.edge ?? null
  const touches = (g: EdgeGeom) => focus !== null && (g.edge.from === focus || g.edge.to === focus)

  // Edges.
  ctx.lineCap = 'round'
  for (const g of geoms) {
    const rate = scene.rates.get(g.key) ?? g.edge.rate
    const dead = g.edge.kind === 'deadletter'
    const lit = g.key === focusEdge || touches(g)
    const dim = (focus !== null || focusEdge !== null) && !lit
    const base = dead ? p.danger : rate > 0 ? p.accent : p.muted
    const alpha = lit ? 0.95 : rate > 0 ? (dead ? 0.7 : 0.42) : 0.22
    ctx.strokeStyle = withAlpha(base, dim ? alpha * 0.4 : alpha)
    ctx.lineWidth = edgeWidth(rate) + (lit ? 1 : 0)
    ctx.setLineDash(dead ? [5, 4] : [])
    ctx.beginPath()
    ctx.moveTo(g.pts[0][0], g.pts[0][1])
    for (let i = 1; i < g.pts.length; i++) ctx.lineTo(g.pts[i][0], g.pts[i][1])
    ctx.stroke()
  }
  ctx.setLineDash([])

  // Particles, batched per colour.
  for (const dead of [false, true]) {
    ctx.fillStyle = dead ? p.danger : p.accent
    ctx.beginPath()
    for (const g of geoms) {
      if ((g.edge.kind === 'deadletter') !== dead) continue
      const r = 1.4 + edgeWidth(scene.rates.get(g.key) ?? g.edge.rate) * 0.32
      for (const s of scene.particles.on(g.key)) {
        const [x, y] = pointAt(g, s)
        ctx.moveTo(x + r, y)
        ctx.arc(x, y, r, 0, Math.PI * 2)
      }
    }
    ctx.fill()
  }

  // Edge rate labels: the selected or hovered edge, else the busiest few with room.
  ctx.font = `500 9px ${FONT}`
  const labelled = geoms
    .filter(g => (scene.rates.get(g.key) ?? 0) >= 0.05)
    .sort((a, b) => (scene.rates.get(b.key) ?? 0) - (scene.rates.get(a.key) ?? 0))
    .slice(0, 6)
  for (const g of geoms) if ((g.key === focusEdge || touches(g)) && !labelled.includes(g)) labelled.push(g)
  for (const g of labelled) {
    const rate = scene.rates.get(g.key) ?? g.edge.rate
    if (g.length < 60 && g.key !== focusEdge) continue
    const [x, y] = pointAt(g, g.length / 2)
    const text = `${compact(rate)}/s`
    const tw = ctx.measureText(text).width + 6
    ctx.fillStyle = withAlpha(p.bg, 0.85)
    roundRect(ctx, x - tw / 2, y - 6.5, tw, 13, 4)
    ctx.fill()
    ctx.fillStyle = g.edge.kind === 'deadletter' ? p.danger : withAlpha(p.fg, 0.85)
    ctx.textAlign = 'center'
    ctx.fillText(text, x, y + 0.5)
    ctx.textAlign = 'left'
  }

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
  const tone = toneColor(p, n.tone)
  const expanded = scene.expand?.includes(n.id) || scene.expand?.includes(n.id + '*')
  roundRect(ctx, b.x, b.y, b.w, b.h, 6)
  ctx.fillStyle = p.surface
  ctx.fill()
  ctx.lineWidth = hot ? 1.5 : 1
  ctx.strokeStyle = tone ?? withAlpha(hot ? p.fg : p.border, 0.9)
  ctx.stroke()

  const mid = b.y + b.h / 2
  const left = b.x + 7, right = b.x + b.w - 7
  const value = compact(n.depth ?? 0)
  ctx.font = `500 11px ${FONT}`
  const valueWidth = ctx.measureText(value).width
  ctx.textAlign = 'right'
  ctx.fillStyle = tone ?? p.fg
  ctx.fillText(value, right, mid)
  ctx.textAlign = 'left'
  ctx.fillStyle = p.muted
  ctx.fillText(expanded ? '▾' : '▸', left, mid)

  const textLeft = left + 12
  const usable = Math.max(0, right - valueWidth - 10 - textLeft)
  const countText = `${group.count} queues`
  ctx.font = `400 10px ${FONT}`
  const countWidth = ctx.measureText(countText).width
  ctx.font = `700 12px ${FONT}`
  const fullLabelWidth = ctx.measureText(n.label).width
  const stack = fullLabelWidth + countWidth + 6 > usable
  const textWidth = stack ? Math.max(fullLabelWidth, countWidth) : fullLabelWidth + countWidth + 6
  const remaining = usable - textWidth - 6
  const stripWidth = remaining >= 40 ? Math.min(112, remaining) : 0
  const stripLeft = right - valueWidth - 10 - stripWidth
  const textRoom = usable - (stripWidth ? stripWidth + 6 : 0)
  ctx.fillStyle = p.fg
  const label = fit(ctx, n.label, stack ? textRoom : textRoom - countWidth - 6)
  const labelWidth = ctx.measureText(label).width
  ctx.fillText(label, textLeft, stack ? mid - 6 : mid)
  ctx.font = `400 10px ${FONT}`
  ctx.fillStyle = p.muted
  ctx.fillText(fit(ctx, countText, stack ? textRoom : textRoom - labelWidth - 6), stack ? textLeft : textLeft + labelWidth + 6, stack ? mid + 6 : mid)

  const cells = stripWidth ? Math.min(24, group.members.length) : 0
  const warnAt = scene.warnAt ?? 1000
  const rampAt = warnAt > 0 ? warnAt : Math.max(1, scene.dangerAt ?? 10000)
  const slot = cells ? stripWidth / cells : 0
  for (let i = 0; i < cells; i++) {
    const members = group.members.slice(Math.floor(i * group.members.length / cells), Math.floor((i + 1) * group.members.length / cells))
    const depth = Math.max(0, ...members.map(m => m.depth))
    const dead = members.some(m => m.dlq && m.depth > 0)
    const fraction = Math.sqrt(Math.min(1, depth / rampAt))
    ctx.fillStyle = dead ? p.danger :
      depth === 0 ? withAlpha(p.muted, 0.1) :
      warnAt > 0 && depth >= warnAt ? p.warn : withAlpha(p.accent, 0.18 + 0.82 * fraction)
    const cellWidth = Math.max(0, slot - Math.min(2, slot * 0.25))
    if (cellWidth > 0) {
      roundRect(ctx, stripLeft + slot * i, mid - 6, cellWidth, 12, Math.min(2, cellWidth / 2))
      ctx.fill()
    }
  }
}

function drawNode(ctx: CanvasRenderingContext2D, scene: Scene, n: FlowNode, b: Box, hot: boolean, selected: boolean, twoLine: boolean) {
  const p = scene.palette
  const more = n.more !== undefined
  const tone = toneColor(p, n.tone)
  const depth = n.depth ?? 0

  // Glow: queues with depth, stronger when warning/danger; loaded DLQs pulse.
  if (n.kind === 'queue' && depth > 0 && !more) {
    const pulse = n.dlq ? 0.5 + 0.5 * Math.sin(scene.time * 4) : 1
    const glow = tone ?? p.accent
    ctx.save()
    ctx.shadowColor = withAlpha(glow, (n.dlq ? 0.35 + 0.45 * pulse : tone ? 0.55 : 0.28))
    ctx.shadowBlur = Math.min(22, 4 + 3 * Math.log10(1 + depth)) * (n.dlq ? 0.6 + 0.6 * pulse : 1)
    ctx.fillStyle = p.surface
    roundRect(ctx, b.x, b.y, b.w, b.h, 6)
    ctx.fill()
    ctx.restore()
  }

  roundRect(ctx, b.x, b.y, b.w, b.h, 6)
  ctx.fillStyle = p.surface
  ctx.fill()
  // Depth fill: the share of the box drawn behind the label grows with log(depth).
  if (n.kind === 'queue' && depth > 0) {
    const f = Math.min(1, Math.log10(1 + depth) / 5)
    ctx.save()
    roundRect(ctx, b.x, b.y, b.w, b.h, 6)
    ctx.clip()
    ctx.fillStyle = withAlpha(tone ?? p.accent, tone ? 0.22 : 0.13)
    ctx.fillRect(b.x, b.y, b.w * f, b.h)
    ctx.restore()
  }
  ctx.lineWidth = selected ? 2 : 1
  ctx.strokeStyle = selected ? p.accent : tone ? withAlpha(tone, 0.9) : withAlpha(p.border, hot ? 1 : 0.9)
  if (hot && !selected && !tone) ctx.strokeStyle = withAlpha(p.fg, 0.55)
  ctx.setLineDash(more ? [3, 3] : [])
  roundRect(ctx, b.x + 0.5, b.y + 0.5, b.w - 1, b.h - 1, 6)
  ctx.stroke()
  ctx.setLineDash([])

  // Kind mark on the left edge.
  ctx.fillStyle = n.kind === 'queue' && n.dlq ? p.danger : n.kind === 'exchange' ? withAlpha(p.accent, 0.8) : withAlpha(p.muted, 0.8)
  if (!more) {
    ctx.beginPath()
    if (n.kind === 'exchange') {
      const cx = b.x + 8, cy = b.y + b.h / 2
      ctx.moveTo(cx, cy - 3.5); ctx.lineTo(cx + 3.5, cy); ctx.lineTo(cx, cy + 3.5); ctx.lineTo(cx - 3.5, cy); ctx.closePath()
    } else if (n.kind === 'queue') {
      ctx.rect(b.x + 5, b.y + b.h / 2 - 3.5, 6, 7)
    } else {
      ctx.arc(b.x + 8, b.y + b.h / 2, 3, 0, Math.PI * 2)
    }
    ctx.fill()
  }

  // Compact queue rows have one centered line even when the column is wide.
  const showSub = twoLine && n.kind !== 'queue' && b.h >= 30 && !!n.sub
  // Text: label (and a second line when tall enough), value on the right.
  const value = n.kind === 'queue' ? (depth > 0 ? compact(depth) : '') : (n.rateOut ?? 0) > 0 ? `${compact(n.rateOut ?? 0)}/s` : ''
  ctx.font = `500 9.5px ${FONT}`
  const vw = value ? ctx.measureText(value).width + 6 : 0
  const left = b.x + (more ? 7 : 15)
  const room = b.x + b.w - left - vw - 4
  const mid = b.y + b.h / 2
  if (value) {
    ctx.fillStyle = tone ?? withAlpha(p.fg, 0.7)
    ctx.textAlign = 'right'
    ctx.fillText(value, b.x + b.w - 5, showSub ? b.y + 10.5 : mid)
    ctx.textAlign = 'left'
  }
  ctx.font = `${more ? 400 : 500} 11px ${FONT}`
  ctx.fillStyle = more ? withAlpha(p.fg, 0.6) : p.fg
  if (showSub) {
    ctx.fillText(fit(ctx, n.label, room), left, b.y + 10.5)
    if (n.sub) {
      ctx.font = `400 9.5px ${FONT}`
      ctx.fillStyle = withAlpha(p.muted, 0.95)
      ctx.fillText(fit(ctx, n.sub, b.x + b.w - left - 5), left, b.y + 22)
    }
  } else {
    ctx.fillText(fit(ctx, n.label, room), left, mid)
  }
}
