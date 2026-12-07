// JCEF renders the panel off-screen (OSR), and Chromium's native <select> popup is never painted
// there: a click does nothing and only the keyboard can change the value. In JCEF this swaps the
// native popup for a small DOM list that sets the value and fires input/change like the real one.
const STYLE = `
.rmq-select-popup{position:fixed;z-index:2147483647;min-width:120px;max-height:320px;overflow:auto;
  background:var(--card,#1f2026);color:var(--fg,#e7e7ea);border:1px solid var(--border,#34363d);
  border-radius:6px;box-shadow:0 8px 24px rgba(0,0,0,.35);padding:4px 0;font:inherit;font-size:12px}
.rmq-select-popup div{padding:4px 12px;white-space:nowrap;cursor:default}
.rmq-select-popup div[aria-selected=true]{color:var(--accent,#ff7a1a)}
.rmq-select-popup div.active{background:var(--hover,rgba(127,127,127,.14))}
.rmq-select-popup div[aria-disabled=true]{opacity:.45}
.rmq-select-popup .group{color:var(--muted,#9a9ca5);font-size:11px;padding-top:6px}`

export function installSelectPopup(doc: Document = document): void {
  const style = doc.createElement('style')
  style.textContent = STYLE
  doc.head.appendChild(style)
  let popup: HTMLDivElement | null = null
  let owner: HTMLSelectElement | null = null
  let move: (delta: number) => void = () => {}
  let pick: () => void = () => {}

  const close = () => { popup?.remove(); popup = null; owner = null }
  const choose = (select: HTMLSelectElement, index: number) => {
    close()
    if (select.selectedIndex === index) return
    select.selectedIndex = index
    select.dispatchEvent(new Event('input', { bubbles: true }))
    select.dispatchEvent(new Event('change', { bubbles: true }))
  }

  function open(select: HTMLSelectElement) {
    close()
    owner = select
    const list = doc.createElement('div')
    popup = list
    list.className = 'rmq-select-popup'
    list.setAttribute('role', 'listbox')
    const rows: HTMLDivElement[] = []
    let active = select.selectedIndex
    const setActive = (index: number) => {
      rows[active]?.classList.remove('active')
      active = index
      rows[active]?.classList.add('active')
      rows[active]?.scrollIntoView({ block: 'nearest' })
    }
    let lastGroup: Element | null = null
    Array.from(select.options).forEach((option, index) => {
      const group = option.parentElement instanceof HTMLOptGroupElement ? option.parentElement : null
      if (group && group !== lastGroup) {
        const head = doc.createElement('div')
        head.className = 'group'
        head.textContent = group.label
        list.appendChild(head)
      }
      lastGroup = group
      const row = doc.createElement('div')
      row.setAttribute('role', 'option')
      row.textContent = option.label || option.text
      row.setAttribute('aria-selected', String(index === select.selectedIndex))
      if (option.disabled) row.setAttribute('aria-disabled', 'true')
      row.addEventListener('mouseenter', () => setActive(index))
      row.addEventListener('mousedown', e => { e.preventDefault(); e.stopPropagation(); if (!option.disabled) choose(select, index) })
      rows[index] = row
      list.appendChild(row)
    })
    move = delta => {
      let next = active
      for (let i = 0; i < rows.length; i++) { next = (next + delta + rows.length) % rows.length; if (!select.options[next]?.disabled) break }
      setActive(next)
    }
    pick = () => { if (active >= 0 && !select.options[active]?.disabled) choose(select, active) }
    doc.body.appendChild(list)
    const r = select.getBoundingClientRect()
    const h = list.offsetHeight
    const below = window.innerHeight - r.bottom
    list.style.minWidth = `${Math.max(120, r.width)}px`
    list.style.left = `${Math.max(4, Math.min(r.left, window.innerWidth - list.offsetWidth - 4))}px`
    list.style.top = `${below >= h + 4 || below >= r.top ? r.bottom + 2 : Math.max(4, r.top - h - 2)}px`
    setActive(active)
  }

  doc.addEventListener('mousedown', e => {
    const target = e.target as Element | null
    if (popup && target && popup.contains(target)) return
    const select = target?.closest?.('select') as HTMLSelectElement | null
    if (select && !select.multiple && !select.disabled && (select.size || 1) <= 1) {
      e.preventDefault()
      select.focus()
      if (owner === select) close(); else open(select)
      return
    }
    close()
  }, true)
  doc.addEventListener('keydown', e => {
    if (!popup) return
    if (e.key === 'Escape') { e.preventDefault(); close() }
    else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); move(e.key === 'ArrowDown' ? 1 : -1) }
    else if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick() }
    else if (e.key === 'Tab') close()
  }, true)
  window.addEventListener('resize', close)
  window.addEventListener('blur', close)
  doc.addEventListener('scroll', e => { if (popup && !popup.contains(e.target as Node)) close() }, true)
}
