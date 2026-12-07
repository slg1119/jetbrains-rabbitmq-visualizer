// Builds each .shot from vertical slices of a panel capture in build/media (see scripts/shoot-media.mjs).
// data-cuts="header,Watched queues:Nodes" — "header" is the title bar and tabs; "A:B" runs from label A's top
// to label B's top (labels are measured by the shoot script into build/media/layout.js). "A:B+12" adds px to B,
// "120-480" is a raw CSS-px range.
const SHOTS = '../../build/media/'
const W = 460
for (const el of document.querySelectorAll('.shot')) {
  const name = el.dataset.src, L = window.LAYOUT[name], s = Number(el.dataset.scale || 1)
  el.style.width = `${W * s}px`
  const pos = (label, edge) => {
    const m = label.match(/^(.*?)([+-]\d+)?$/); const key = m[1].trim(), off = Number(m[2] || 0)
    if (key === 'end') return L.height + off
    if (key === 'tabs') return L.tabs + off
    if (/^\d+$/.test(key)) return Number(key) + off
    if (!L[key]) throw new Error(`${name}: no label ${key}`)
    return L[key][edge] + off
  }
  for (const range of el.dataset.cuts.split(',')) {
    let a, b
    if (range === 'header') { a = 0; b = L.tabs + 6 }
    else if (/^\d+-\d+$/.test(range)) [a, b] = range.split('-').map(Number)
    else { const [x, y] = range.split(':'); a = pos(x, 0) - 8; b = pos(y, 0) - 8 }
    const part = document.createElement('div')
    part.style.height = `${(b - a) * s}px`
    const img = new Image(); img.src = `${SHOTS}${name}.png`
    img.style.top = `${-a * s}px`; img.style.width = `${W * s}px`
    part.appendChild(img); el.appendChild(part)
  }
}
