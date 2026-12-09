// Lanes: a queue is a lane of waiting messages. Draws horizontal lanes with packed message dashes that
// head toward data-head (x where the product starts). Deterministic: same canvas, same picture.
// <body data-head="620" data-top="430" data-dlq="3"> — lanes start at data-top; data-dlq lanes carry dead letters.
(() => {
  const b = document.body, W = 1600, H = 1000
  const head = Number(b.dataset.head || 640), top = Number(b.dataset.top || 420), dlq = Number(b.dataset.dlq || 0)
  const gap = 30
  let seed = Number(b.dataset.seed || 7)
  const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647
  const ns = 'http://www.w3.org/2000/svg'
  const svg = document.createElementNS(ns, 'svg')
  svg.setAttribute('class', 'lanes'); svg.setAttribute('width', W); svg.setAttribute('height', H)
  const add = (tag, attrs) => { const el = document.createElementNS(ns, tag); for (const k in attrs) el.setAttribute(k, attrs[k]); svg.append(el); return el }
  const defs = add('defs', {})
  defs.innerHTML = `<linearGradient id="fade" x1="0" x2="1"><stop offset="0" stop-color="#14203a" stop-opacity="0"/><stop offset=".35" stop-color="#14203a" stop-opacity=".09"/><stop offset="1" stop-color="#14203a" stop-opacity=".12"/></linearGradient>
    <linearGradient id="quiet" x1="0" x2="1"><stop offset="0" stop-color="#fff" stop-opacity="0"/><stop offset="${Math.max(.05, (head - 520) / W)}" stop-color="#fff" stop-opacity="0"/><stop offset="${(head - 140) / W}" stop-color="#fff" stop-opacity="1"/></linearGradient>
    <mask id="m"><rect width="${W}" height="${H}" fill="url(#quiet)"/></mask>`
  const group = add('g', { mask: 'url(#m)' })
  const put = (tag, attrs) => { const el = document.createElementNS(ns, tag); for (const k in attrs) el.setAttribute(k, attrs[k]); group.append(el); return el }
  const lanes = []
  for (let y = top; y < H + gap; y += gap) lanes.push(y)
  const dead = new Set(lanes.slice(-dlq - 2, -2).filter(() => dlq))
  for (const y of lanes) {
    put('rect', { x: 0, y: y - .5, width: W, height: 1, fill: 'url(#fade)' })
    // Backlog depth: deeper lanes hold more; messages pack up against the head with tiny gaps, then thin out.
    const depth = 4 + Math.floor(rand() * 9) + Math.floor((y - top) / gap * .8)
    let x = head - 6
    for (let i = 0; i < depth && x > 40; i++) {
      const w = 12 + Math.floor(rand() * 26)
      x -= w
      const live = rand() < .16 && i < 6
      const isDead = dead.has(y)
      const fill = isDead ? '#ef4e4e' : live ? '#f2a516' : '#14203a'
      const op = isDead ? (.9 - i * .06) : live ? .95 : Math.max(.05, .3 - i * .022)
      put('rect', { x, y: y - 3.5, width: w, height: 7, rx: 3.5, fill, 'fill-opacity': op })
      x -= 5 + (i > 5 ? Math.floor(rand() * 26 * (i - 4)) : 0)
    }
  }
  b.prepend(svg)
})()
