// Builds each .shot from vertical slices of a panel capture in build/media (see scripts/shoot-media.mjs).
// data-cuts="0:Throughput-14,Queues by depth:content" uses CSS pixels, measured edges or label tops
// from build/media/layout.js. Offsets are explicit so adjacent slices never repeat part of the rail.
const SHOTS = '../../build/media/'
for (const el of document.querySelectorAll('.shot')) {
  const name = el.dataset.src, L = window.LAYOUT[name], s = Number(el.dataset.scale || 1)
  const W = L.width
  el.style.width = `${W * s}px`
  if (el.hasAttribute('data-hide-rail')) el.style.marginLeft = `${-L.rail * s}px`
  const pos = label => {
    const m = label.match(/^(.*?)([+-]\d+)?$/); const key = m[1].trim(), off = Number(m[2] || 0)
    if (/^\d+$/.test(key)) return Number(key) + off
    if (L[key] == null) throw new Error(`${name}: no label ${key}`)
    return (Array.isArray(L[key]) ? L[key][0] : L[key]) + off
  }
  for (const range of el.dataset.cuts.split(',')) {
    const [a, b] = range.split(':').map(pos)
    if (!(0 <= a && a < b && b <= L.height)) throw new Error(`${name}: invalid cut ${range} (${a} to ${b})`)
    const part = document.createElement('div')
    part.style.height = `${(b - a) * s}px`
    const img = new Image(); img.src = `${SHOTS}${name}.png`
    img.style.top = `${-a * s}px`; img.style.width = `${W * s}px`
    part.appendChild(img); el.appendChild(part)
  }
}
