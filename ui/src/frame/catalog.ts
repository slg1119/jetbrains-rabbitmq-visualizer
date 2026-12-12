// Orca's component catalog drawn as plain DOM, for the html panel (src/frame/orca.ts re-exports
// these). Props follow .orca/types/orca (the components panel catalog); styles are in ./frame.css and
// follow Orca's theme through its --orca-* variables. Uncontrolled state (a Tabs' defaultValue, a
// Table's own selection, a Tree's own open items) is kept per label.
import { h, isVNode, type VNode } from './dom.ts'
import { schedule, shell, env } from './orca.ts'

type Node = unknown
type Tone = 'neutral' | 'accent' | 'success' | 'warning' | 'danger'
type Gap = 'none' | 'xs' | 'sm' | 'md' | 'lg'
type Press = () => unknown
type WithChildren = { children?: Node }

const cx = (...parts: (string | false | null | undefined)[]) => parts.filter(Boolean).join(' ')
const own = new Map<string, unknown>()
function state<T>(id: string, initial: T): [T, (next: T) => void] {
  const value = (own.has(id) ? own.get(id) : initial) as T
  return [value, next => { own.set(id, next); schedule() }]
}
let uid = 0
const ids = new Map<string, string>()
const idFor = (label: string) => { let id = ids.get(label); if (!id) { id = `o${++uid}`; ids.set(label, id) } return id }

// ---------------------------------------------------------------------------
// Icons (stroke paths on a 24 grid)

const ICONS: Record<string, string> = {
  add: 'M5 12h14M12 5v14', remove: 'M5 12h14',
  delete: 'M3 6h18M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2M10 11v6M14 11v6',
  edit: 'M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z',
  refresh: 'M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8M21 3v5h-5',
  search: 'M11 19a8 8 0 1 0 0-16 8 8 0 0 0 0 16ZM21 21l-4.3-4.3',
  settings: 'M4 21v-7M4 10V3M12 21v-9M12 8V3M20 21v-5M20 12V3M1 14h6M9 8h6M17 16h6',
  check: 'M20 6 9 17l-5-5', close: 'M18 6 6 18M6 6l12 12',
  info: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20ZM12 16v-4M12 8h.01',
  warning: 'M21.73 18l-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3ZM12 9v4M12 17h.01',
  error: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20ZM15 9l-6 6M9 9l6 6',
  'open-external': 'M15 3h6v6M10 14 21 3M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6',
  copy: 'M9 9h11v11H9zM5 15H4V4h11v1',
  download: 'M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4M7 10l5 5 5-5M12 15V3',
  eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12ZM15 12a3 3 0 1 1-6 0 3 3 0 0 1 6 0Z',
  upload: 'M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4M17 8l-5-5-5 5M12 3v12',
  play: 'M6 3l14 9-14 9V3z', pause: 'M6 4h4v16H6zM14 4h4v16h-4z', stop: 'M5 5h14v14H5z',
  more: 'M5 12h.01M12 12h.01M19 12h.01', expand: 'm6 9 6 6 6-6', collapse: 'm18 15-6-6-6 6', next: 'm9 18 6-6-6-6',
  filter: 'M22 3H2l8 9.46V19l4 2v-8.54L22 3z',
  link: 'M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71',
  star: 'M12 2l3.09 6.26L22 9.27l-5 4.87 1.18 6.88L12 17.77l-6.18 3.25L7 14.14 2 9.27l6.91-1.01L12 2z',
  activity: 'M22 12h-4l-3 9L9 3l-3 9H2',
  topology: 'M9 3h6v6H9zM3 15h6v6H3zM15 15h6v6h-6zM12 9v3M6 15v-3h12v3',
  branch: 'M6 3v12M18 9a3 3 0 1 0 0-6 3 3 0 0 0 0 6ZM6 21a3 3 0 1 0 0-6 3 3 0 0 0 0 6ZM18 9a9 9 0 0 1-9 9',
  database: 'M12 8c4.97 0 9-1.34 9-3s-4.03-3-9-3-9 1.34-9 3 4.03 3 9 3ZM3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5M3 12c0 1.66 4 3 9 3s9-1.34 9-3',
  file: 'M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V7ZM14 2v4a2 2 0 0 0 2 2h4',
  folder: 'M20 20a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.69-.9L9.6 3.9A2 2 0 0 0 7.93 3H4a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2Z',
  zap: 'M4 14a1 1 0 0 1-.78-1.63l9.9-10.2a.5.5 0 0 1 .86.46l-1.92 6.02A1 1 0 0 0 13 10h7a1 1 0 0 1 .78 1.63l-9.9 10.2a.5.5 0 0 1-.86-.46l1.92-6.02A1 1 0 0 0 11 14z',
  bell: 'M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9M10.3 21a1.94 1.94 0 0 0 3.4 0',
  gauge: 'm12 14 4-4M3.34 19a10 10 0 1 1 17.32 0',
  plug: 'M12 22v-5M9 8V2M15 8V2M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z',
  globe: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20ZM2 12h20M12 2a14.5 14.5 0 0 0 0 20 14.5 14.5 0 0 0 0-20',
  terminal: 'm4 17 6-6-6-6M12 19h8', layers: 'm12 2 10 5-10 5L2 7l10-5ZM2 17l10 5 10-5M2 12l10 5 10-5'
}
export function Icon({ name, size = 14 }: { name?: string; size?: number }) {
  if (!name) return null
  return h('svg', { class: 'o-icon', width: size, height: size, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': 2, 'stroke-linecap': 'round', 'stroke-linejoin': 'round', 'aria-hidden': 'true' },
    h('path', { d: ICONS[name] ?? 'M12 20a8 8 0 1 0 0-16 8 8 0 0 0 0 16Z' }))
}

// ---------------------------------------------------------------------------
// Layout

export function Stack({ gap = 'md', align, children }: WithChildren & { gap?: Gap; align?: string }) {
  return h('div', { class: cx('o-stack', `g-${gap}`, align ? `ai-${align}` : 'ai-auto') }, children)
}
export function Row({ gap = 'sm', align = 'center', justify, wrap, children }: WithChildren & { gap?: Gap; align?: string; justify?: string; wrap?: boolean }) {
  return h('div', { class: cx('o-row', `g-${gap}`, `ai-${align}`, justify && `jc-${justify}`, wrap && 'wrap') }, children)
}
const SPACE: Record<Gap, string> = { none: '0', xs: '4px', sm: '8px', md: '12px', lg: '16px' }
const len = (v: number | string | undefined) => v === undefined ? undefined : typeof v === 'number' ? `${v}px` : v
type BoxProps = WithChildren & {
  className?: string; tooltip?: string; onRowPress?: Press; onMenuDismiss?: Press
  direction?: 'row' | 'column'; gap?: Gap; padding?: Gap; paddingX?: Gap; paddingY?: Gap; margin?: Gap; align?: string; justify?: string; wrap?: boolean
  grow?: boolean; shrink?: boolean; width?: number | string; height?: number | string; minWidth?: number | string; minHeight?: number | string
  maxWidth?: number | string; maxHeight?: number | string; columns?: number; scroll?: 'x' | 'y' | 'both'; border?: boolean | Tone
  radius?: 'none' | 'sm' | 'md' | 'lg' | 'full'; background?: 'none' | 'muted' | 'card' | Tone
}
export function Box(p: BoxProps) {
  const style: Record<string, string | undefined> = {
    gap: p.gap ? SPACE[p.gap] : undefined,
    'padding-top': SPACE[p.paddingY ?? p.padding ?? 'none'], 'padding-bottom': SPACE[p.paddingY ?? p.padding ?? 'none'],
    'padding-left': SPACE[p.paddingX ?? p.padding ?? 'none'], 'padding-right': SPACE[p.paddingX ?? p.padding ?? 'none'],
    margin: p.margin ? SPACE[p.margin] : undefined,
    width: len(p.width), height: len(p.height), 'min-width': len(p.minWidth), 'min-height': len(p.minHeight), 'max-width': len(p.maxWidth), 'max-height': len(p.maxHeight),
    'grid-template-columns': p.columns ? `repeat(${p.columns}, minmax(0, 1fr))` : undefined,
    'flex-grow': p.grow ? '1' : undefined, 'flex-shrink': p.shrink === false ? '0' : undefined,
    overflow: p.scroll === 'both' ? 'auto' : undefined, 'overflow-x': p.scroll === 'x' ? 'auto' : undefined, 'overflow-y': p.scroll === 'y' ? 'auto' : undefined
  }
  for (const k of Object.keys(style)) if (style[k] === undefined) delete style[k]
  return h('div', {
    class: cx('o-box', p.className, p.columns ? 'grid' : p.direction === 'row' ? 'dir-row' : 'dir-col', p.align && `ai-${p.align}`, p.justify && `jc-${p.justify}`, p.wrap && 'wrap',
      p.border && (p.border === true ? 'bordered' : `bordered b-${p.border}`), p.radius && `r-${p.radius}`, p.background && p.background !== 'none' && `bg-${p.background}`),
    style, title: p.tooltip,
    onClick: p.onRowPress ? (e: MouseEvent) => {
      if (!(e.target as Element).closest('button, a, input, select, textarea, summary')) void p.onRowPress?.()
    } : undefined,
    onKeyDown: p.onMenuDismiss ? (e: KeyboardEvent) => {
      if (e.key === 'Escape') { (e.currentTarget as HTMLElement).querySelector('button')?.focus(); void p.onMenuDismiss?.() }
    } : undefined,
    onFocusOut: p.onMenuDismiss ? (e: FocusEvent) => {
      if (!(e.currentTarget as HTMLElement).contains(e.relatedTarget as globalThis.Node | null)) void p.onMenuDismiss?.()
    } : undefined
  }, p.children)
}
/** Design kit layout extension; the testing renderer uses Box instead. */
export const KitBox = Box

let chartSequence = 0
export function ChartSvg({ width, height, paths, label, compact, endpoint }: {
  width: number; height: number; paths: { line: string; area?: string; tone: string }[]; label: string; compact?: boolean; endpoint?:boolean
}) {
  const gradient = 'f1-chart-' + (++chartSequence)
  return h('svg', { class: cx('d-chart-svg', compact && 'd-chart-compact'), viewBox: `0 0 ${width} ${height}`, width, height, preserveAspectRatio: 'none', role: 'img', 'aria-label': label },
    !compact && h('defs', null,
      h('linearGradient', {id:gradient,gradientUnits:'userSpaceOnUse',x1:0,y1:0,x2:width,y2:0},h('stop',{offset:'0%', 'stop-color':'var(--f1-chart-start)'}),h('stop',{offset:'55%', 'stop-color':'var(--f1-chart-mid)'}),h('stop',{offset:'100%', 'stop-color':'var(--f1-chart-end)'})),
      h('linearGradient',{id:gradient+'-fill',x1:'0%',y1:'0%',x2:'0%',y2:'100%'},h('stop',{offset:'0%','stop-color':'var(--f1-chart-mid)','stop-opacity':'.2'}),h('stop',{offset:'100%','stop-color':'var(--f1-chart-mid)','stop-opacity':'0'}))),
    paths.map((p,i) => h('g', { class: `d-chart-tone-${p.tone}` },
      p.area ? h('path', { d: p.area, class: 'd-chart-fill', style: !compact && i===0 ? {fill:'url(#'+gradient+'-fill)',opacity:'1'} : undefined }) : null,
      h('path', { d: p.line, fill: 'none', class: 'd-chart-line', style: !compact ? {stroke:i===0 ? 'url(#'+gradient+')' : 'var(--f1-out)'} : undefined, 'vector-effect': 'non-scaling-stroke' }),
      endpoint && p.line && i===0 ? h('circle',{cx:width-2,cy:Math.max(2,Math.min(height-2,Number(p.line.trim().split(/\s+/).at(-1)))),r:3,fill:compact?'var(--chart-color)':'var(--f1-chart-end)',stroke:'var(--card)','stroke-width':1}) : null)))
}

export function Grid({ columns = 2, minItemWidth, gap = 'md', children }: WithChildren & { columns?: number; minItemWidth?: 'xs' | 'sm' | 'md' | 'lg'; gap?: Gap }) {
  const min = minItemWidth ? { xs: '80px', sm: '140px', md: '200px', lg: '280px' }[minItemWidth] : null
  return h('div', { class: cx('o-grid', `g-${gap}`), style: { 'grid-template-columns': min ? `repeat(auto-fill, minmax(${min}, 1fr))` : `repeat(${columns}, minmax(0, 1fr))` } }, children)
}
export function Card({ title, description, children }: WithChildren & { title?: string; description?: string }) {
  return h('section', { class: 'o-card' },
    title || description ? h('header', { class: 'o-card-head' }, title ? h('div', { class: 'o-card-title' }, title) : null, description ? h('div', { class: 'o-muted o-xs' }, description) : null) : null,
    h('div', { class: 'o-stack g-sm ai-auto' }, children))
}
export function Separator({ orientation = 'horizontal' }: { orientation?: 'horizontal' | 'vertical' }) {
  return h('div', { class: cx('o-sep', orientation === 'vertical' && 'vertical'), role: 'separator', 'aria-orientation': orientation })
}
export function Toolbar({ label, gap = 'sm', children }: WithChildren & { label: string; gap?: Gap }) {
  return h('div', { class: cx('o-row', `g-${gap}`, 'ai-center', 'wrap'), role: 'toolbar', 'aria-label': label }, children)
}
/** Not an Orca component: a host element for imperative DOM (the flow canvas). */
export function Mount({ mount, className }: { mount: (el: HTMLElement) => (() => void) | void; className?: string }) {
  return h('div', { class: cx('o-mount', className), mount })
}

// ---------------------------------------------------------------------------
// Text

export function Text({ tone, muted, size, weight, truncate, children }: WithChildren & { tone?: Tone; muted?: boolean; size?: 'xs' | 'sm' | 'md'; weight?: string; truncate?: boolean }) {
  return h('div', { class: cx('o-text', tone && `t-${tone}`, muted && 'o-muted', size && `o-${size}`, weight && `w-${weight}`, truncate && 'truncate'), title: truncate && typeof children === 'string' ? children : undefined }, children)
}
export function Heading({ level = 1, children }: WithChildren & { level?: 1 | 2 | 3 }) {
  return h(`h${level}`, { class: `o-h o-h${level}` }, children)
}
export function Code({ block, children }: WithChildren & { block?: boolean }) {
  return block ? h('pre', { class: 'o-code block' }, h('code', null, children)) : h('code', { class: 'o-code' }, children)
}
export function Link({ href, onPress, children }: WithChildren & { href?: string; onPress?: Press }) {
  return h('a', {
    class: 'o-link', href: href ?? '#', onClick: (e: Event) => {
      e.preventDefault()
      if (onPress) void onPress()
      else if (href) void shell.openExternal(href)
    }
  }, children ?? href)
}
export function Badge({ tone = 'neutral', children }: WithChildren & { tone?: Tone }) {
  return h('span', { class: cx('o-badge', `t-${tone}`) }, children)
}
export function Markdown({ content }: { content: string }) {
  return h('div', { class: 'o-stack g-sm ai-auto' }, content.split(/\n{2,}/).map(p => h('p', { class: 'o-text' }, p)))
}

// ---------------------------------------------------------------------------
// Relative time (kept current by a shared ticker)

let ticker: ReturnType<typeof setInterval> | undefined
function tick() { if (!ticker) ticker = setInterval(schedule, 15_000) }
export function relative(at: number, format: 'long' | 'short' | 'duration' = 'long') {
  const s = Math.max(0, Math.round((Date.now() - at) / 1000))
  const [n, unit, long] = s < 60 ? [s, 's', 'second'] : s < 3600 ? [Math.floor(s / 60), 'm', 'minute'] : s < 86400 ? [Math.floor(s / 3600), 'h', 'hour'] : [Math.floor(s / 86400), 'd', 'day']
  if (format === 'duration') return `${n}${unit}`
  if (s < 10) return 'just now'
  return format === 'short' ? `${n}${unit} ago` : `${n} ${long}${n === 1 ? '' : 's'} ago`
}
export function RelativeTime({ at, format, tone, muted }: { at: number; format?: 'long' | 'short' | 'duration'; tone?: Tone; muted?: boolean }) {
  tick()
  return h('time', { class: cx('o-time', tone && `t-${tone}`, muted && 'o-muted'), datetime: new Date(at).toISOString(), title: new Date(at).toLocaleString(env.locale) }, relative(at, format))
}

// ---------------------------------------------------------------------------
// Buttons

type ButtonProps = WithChildren & { variant?: 'solid' | 'outline' | 'ghost'; tone?: Tone; size?: 'xs' | 'sm' | 'md'; icon?: string; tooltip?: string; disabled?: boolean; onPress?: Press }
export function Button({ variant = 'solid', tone = 'neutral', size = 'md', icon, tooltip, disabled, onPress, children }: ButtonProps) {
  return h('button', { type: 'button', class: cx('o-btn', `v-${variant}`, `t-${tone}`, `s-${size}`), disabled: !!disabled, title: tooltip, onClick: () => { if (!disabled) void onPress?.() } },
    Icon({ name: icon }), children ? h('span', null, children) : null)
}
export function IconButton({ icon, label, tooltip, variant = 'ghost', tone = 'neutral', size = 'md', disabled, onPress }: Omit<ButtonProps, 'children'> & { icon: string; label: string }) {
  return h('button', { type: 'button', class: cx('o-btn', 'icon', `v-${variant}`, `t-${tone}`, `s-${size}`), disabled: !!disabled, 'aria-label': label, title: tooltip ?? label, onClick: () => { if (!disabled) void onPress?.() } },
    Icon({ name: icon, size: 15 }))
}

// ---------------------------------------------------------------------------
// Fields

const fieldLabel = (label: string, hidden?: boolean) => h('span', { class: cx('o-label', hidden && 'sr-only') }, label)
const valueProps = (value: unknown, defaultValue: unknown) => value !== undefined ? { value } : defaultValue !== undefined ? { init: { value: defaultValue } } : {}

type InputProps = { label: string; labelHidden?: boolean; value?: string; defaultValue?: string; placeholder?: string; type?: 'text' | 'search' | 'password'; maxLength?: number; invalid?: boolean; disabled?: boolean; onChange?: (v: string) => void; onSubmit?: (v: string) => void }
export function Input(p: InputProps) {
  return h('label', { class: 'o-field' }, fieldLabel(p.label, p.labelHidden),
    h('input', {
      class: cx('o-input', p.invalid && 'invalid'), type: p.type ?? 'text', placeholder: p.placeholder, maxlength: p.maxLength, disabled: !!p.disabled,
      'aria-invalid': p.invalid ? 'true' : undefined, autocomplete: 'off', spellcheck: 'false', ...valueProps(p.value, p.defaultValue),
      onInput: (e: Event) => p.onChange?.((e.target as HTMLInputElement).value),
      onKeydown: (e: KeyboardEvent) => { if (e.key === 'Enter' && p.onSubmit) { e.preventDefault(); p.onSubmit((e.target as HTMLInputElement).value) } }
    }))
}
type TextareaProps = Omit<InputProps, 'type'> & { rows?: number }
export function Textarea(p: TextareaProps) {
  return h('label', { class: 'o-field' }, fieldLabel(p.label, p.labelHidden),
    h('textarea', {
      class: cx('o-input', 'o-textarea', p.invalid && 'invalid'), rows: Math.max(2, Math.min(20, p.rows ?? 3)), placeholder: p.placeholder, maxlength: p.maxLength, disabled: !!p.disabled,
      'aria-invalid': p.invalid ? 'true' : undefined, spellcheck: 'false', ...valueProps(p.value, p.defaultValue),
      onInput: (e: Event) => p.onChange?.((e.target as HTMLTextAreaElement).value),
      onKeydown: (e: KeyboardEvent) => { if (e.key === 'Enter' && (e.metaKey || e.ctrlKey) && p.onSubmit) { e.preventDefault(); p.onSubmit((e.target as HTMLTextAreaElement).value) } }
    }))
}
type CheckProps = { label: string; description?: string; checked?: boolean; defaultChecked?: boolean; disabled?: boolean; onChange?: (v: boolean) => void }
const checkedProps = (checked?: boolean, defaultChecked?: boolean) => checked !== undefined ? { checked } : defaultChecked !== undefined ? { init: { checked: defaultChecked } } : {}
export function Switch(p: CheckProps) {
  return h('label', { class: cx('o-check', 'switch', p.disabled && 'disabled') },
    h('input', { type: 'checkbox', role: 'switch', disabled: !!p.disabled, ...checkedProps(p.checked, p.defaultChecked), onChange: (e: Event) => p.onChange?.((e.target as HTMLInputElement).checked) }),
    h('span', { class: 'o-track', 'aria-hidden': 'true' }), h('span', null, p.label))
}
export function Checkbox(p: CheckProps) {
  return h('label', { class: cx('o-check', p.disabled && 'disabled') },
    h('input', { type: 'checkbox', disabled: !!p.disabled, ...checkedProps(p.checked, p.defaultChecked), onChange: (e: Event) => p.onChange?.((e.target as HTMLInputElement).checked) }),
    h('span', { class: 'o-check-text' }, h('span', null, p.label), p.description ? h('span', { class: 'o-muted o-xs' }, p.description) : null))
}
type Option = { value: string; label: string; disabled?: boolean; description?: string }
export function Select(p: { label: string; labelHidden?: boolean; value?: string; defaultValue?: string; placeholder?: string; options: readonly Option[]; disabled?: boolean; onChange?: (v: string) => void }) {
  return h('label', { class: 'o-field inline' }, fieldLabel(p.label, p.labelHidden),
    h('select', { class: 'o-input o-select', disabled: !!p.disabled, ...valueProps(p.value ?? (p.defaultValue === undefined && p.placeholder ? '' : undefined), p.defaultValue), onChange: (e: Event) => p.onChange?.((e.target as HTMLSelectElement).value) },
      p.placeholder ? h('option', { value: '', disabled: true }, p.placeholder) : null,
      p.options.map(o => h('option', { key: o.value, value: o.value, disabled: !!o.disabled }, o.label))))
}
export function RadioGroup(p: { label: string; labelHidden?: boolean; value?: string; defaultValue?: string; options: readonly Option[]; orientation?: 'vertical' | 'horizontal'; disabled?: boolean; onChange?: (v: string) => void }) {
  const name = idFor('radio:' + p.label)
  return h('div', { class: 'o-field', role: 'radiogroup', 'aria-label': p.label }, fieldLabel(p.label, p.labelHidden),
    h('div', { class: cx('o-radios', p.orientation === 'horizontal' && 'horizontal') },
      p.options.map(o => h('label', { key: o.value, class: cx('o-check', (p.disabled || o.disabled) && 'disabled') },
        h('input', { type: 'radio', name, value: o.value, disabled: !!(p.disabled || o.disabled), ...checkedProps(p.value === undefined ? undefined : p.value === o.value, p.defaultValue === undefined ? undefined : p.defaultValue === o.value), onChange: () => p.onChange?.(o.value) }),
        h('span', { class: 'o-check-text' }, h('span', null, o.label), o.description ? h('span', { class: 'o-muted o-xs' }, o.description) : null)))))
}
export function Slider(p: { label: string; labelHidden?: boolean; value?: number; defaultValue?: number; min?: number; max?: number; step?: number; showValue?: boolean; disabled?: boolean; onChange?: (v: number) => void }) {
  return h('label', { class: 'o-field' }, h('span', { class: cx('o-label', p.labelHidden && 'sr-only') }, p.label, p.showValue && p.value !== undefined ? ` · ${p.value}` : ''),
    h('input', { type: 'range', class: 'o-range', min: p.min ?? 0, max: p.max ?? 100, step: p.step ?? 1, disabled: !!p.disabled, ...valueProps(p.value === undefined ? undefined : String(p.value), p.defaultValue === undefined ? undefined : String(p.defaultValue)), onInput: (e: Event) => p.onChange?.(Number((e.target as HTMLInputElement).value)) }))
}
export function Field({ label, description, error, required, children }: WithChildren & { label: string; description?: string; error?: string; required?: boolean }) {
  return h('div', { class: 'o-field' }, h('span', { class: 'o-label' }, label, required ? ' *' : ''), description ? h('span', { class: 'o-muted o-xs' }, description) : null, children, error ? h('span', { class: 'o-xs t-danger' }, error) : null)
}

// ---------------------------------------------------------------------------
// Feedback

export function Callout({ tone = 'neutral', title, icon, children }: WithChildren & { tone?: Tone; title?: string; icon?: string }) {
  const glyph = icon ?? (tone === 'danger' ? 'error' : tone === 'warning' ? 'warning' : tone === 'success' ? 'check' : 'info')
  return h('div', { class: cx('o-callout', `t-${tone}`), role: tone === 'danger' ? 'alert' : 'status' },
    h('span', { class: 'o-callout-icon' }, Icon({ name: glyph })),
    h('div', { class: 'o-stack g-xs ai-auto' }, title ? h('div', { class: 'w-semibold' }, title) : null, typeof children === 'string' ? h('div', null, children) : children))
}
export function Progress({ label, labelHidden, value }: { label: string; labelHidden?: boolean; value?: number }) {
  const pct = value === undefined ? undefined : Math.max(0, Math.min(100, value))
  return h('div', { class: 'o-field' }, labelHidden ? null : h('span', { class: 'o-xs o-muted' }, label),
    h('div', { class: cx('o-progress', pct === undefined && 'indeterminate'), role: 'progressbar', 'aria-label': label, 'aria-valuemin': 0, 'aria-valuemax': 100, 'aria-valuenow': pct },
      h('div', { class: 'o-progress-bar', style: { width: pct === undefined ? '30%' : `${pct}%` } })))
}
export function Spinner({ label, labelHidden }: { label: string; labelHidden?: boolean }) {
  return h('span', { class: 'o-row g-xs ai-center', role: 'status' }, h('span', { class: 'o-spinner', 'aria-hidden': 'true' }), h('span', { class: cx('o-xs o-muted', labelHidden && 'sr-only') }, label))
}
export function Skeleton({ shape = 'text', lines = 1, label }: { shape?: 'text' | 'block' | 'circle'; lines?: number; label?: string }) {
  return h('div', { class: cx('o-skeleton', shape), role: 'status', 'aria-label': label ?? 'Loading' },
    shape === 'text' ? Array.from({ length: Math.max(1, lines) }, (_, i) => h('div', { class: 'o-skel-line', style: { width: i === lines - 1 && lines > 1 ? '60%' : '100%' } })) : null)
}
export function EmptyState({ title, description, icon, children }: WithChildren & { title: string; description?: string; icon?: string }) {
  return h('div', { class: 'o-empty' }, Icon({ name: icon, size: 22 }), h('div', { class: 'w-semibold' }, title), description ? h('div', { class: 'o-muted o-xs' }, description) : null, children)
}

// ---------------------------------------------------------------------------
// Lists

export function List({ label, children }: WithChildren & { label?: string }) {
  return h('div', { class: 'o-list', role: 'list', 'aria-label': label }, children)
}
export function ListItem({ title, description, icon, current, disabled, onPress, children }: WithChildren & { title?: string; description?: string; icon?: string; current?: boolean; disabled?: boolean; onPress?: Press }) {
  const body = [Icon({ name: icon }), h('div', { class: 'o-stack g-none ai-auto grow' }, title ? h('div', null, title) : null, description ? h('div', { class: 'o-muted o-xs' }, description) : null, children)]
  return onPress
    ? h('button', { type: 'button', role: 'listitem', class: cx('o-list-item', 'pressable', current && 'current'), disabled: !!disabled, 'aria-current': current ? 'true' : undefined, onClick: () => void onPress() }, body)
    : h('div', { role: 'listitem', class: cx('o-list-item', current && 'current') }, body)
}

// ---------------------------------------------------------------------------
// Disclosure

export function Collapsible({ title, description, open, defaultOpen, disabled, onChange, children, titleIcon }: WithChildren & { title: string; description?: string; open?: boolean; defaultOpen?: boolean; disabled?: boolean; onChange?: (open: boolean) => void; titleIcon?: string }) {
  return h('details', {
    class: cx('o-collapsible', disabled && 'disabled'), ...(open !== undefined ? { open } : { init: { open: !!defaultOpen } }),
    onToggle: (e: Event) => onChange?.((e.target as HTMLDetailsElement).open)
  },
    h('summary', { class: 'o-summary', onClick: (e: Event) => { if (disabled) e.preventDefault() } }, Icon({ name: 'next', size: 12 }), titleIcon ? h('span', { class: 'f1-disclosure-icon', 'aria-hidden': 'true' }, Icon({ name: titleIcon, size: 16 })) : null, h('span', { class: 'w-medium' }, title), description ? h('span', { class: 'o-muted o-xs' }, description) : null),
    h('div', { class: 'o-collapsible-body o-stack g-sm ai-auto' }, children))
}

export const KitCollapsible = Collapsible

type TabProps = WithChildren & { value: string; label: string; icon?: string; disabled?: boolean }
export function Tab(_: TabProps): VNode | null { return null }
type TabsProps = WithChildren & { label: string; value?: string; defaultValue?: string; onChange?: (v: string) => void }
const viewIcons: Record<string, string> = {
  overview: 'gauge', flow: 'activity', queues: 'layers', exchanges: 'branch', topology: 'topology',
  connections: 'plug', channels: 'link', cluster: 'database', admin: 'settings'
}

function railBrand() {
  return h('div', { class: 'h-brand' },
    h('svg', { width: 20, height: 20, viewBox: '0 0 24 24', 'aria-hidden': 'true' },
      h('path', { d: 'M3 7h12M3 12h18M3 17h9', stroke: 'var(--h-bar)', 'stroke-width': 2.4, 'stroke-linecap': 'round' }),
      h('circle', { cx: 18, cy: 7, r: 2.4, fill: 'var(--h-amber)' }),
      h('circle', { cx: 15, cy: 17, r: 2.4, fill: 'var(--h-coral)' })),
    h('span', null, 'Queue Visualizer'))
}

export function Tabs({ label, value, defaultValue, onChange, children, overflow }: TabsProps & { overflow?: readonly string[] }) {
  const tabs = (Array.isArray(children) ? children.flat(Infinity) : [children]).filter((c): c is VNode => isVNode(c) && c.type === Tab).map(c => c.props as TabProps)
  const [mine, setMine] = state<string | undefined>('tabs:' + label, defaultValue)
  const current = value ?? mine ?? tabs[0]?.value
  const pick = (v: string) => { if (value === undefined) setMine(v); onChange?.(v) }
  const id = idFor('tabs:' + label)
  // An empty secondary group still identifies the shell (for example, SQS).
  const rail = overflow !== undefined
  const move = (e: KeyboardEvent) => {
    const forward = e.key === 'ArrowRight' || (rail && e.key === 'ArrowDown')
    const backward = e.key === 'ArrowLeft' || (rail && e.key === 'ArrowUp')
    if (!forward && !backward) return
    if (rail) e.preventDefault()
    const enabled = tabs.filter(t => !t.disabled)
    const i = enabled.findIndex(t => t.value === current)
    const next = enabled[(i + (forward ? 1 : enabled.length - 1)) % enabled.length]
    if (next) {
      pick(next.value)
      queueMicrotask(() => document.getElementById(`${id}-${next.value}`)?.focus())
    }
  }
  const selected = tabs.find(t => t.value === current)
  const list = h('div', { class: 'o-tablist', role: 'tablist', 'aria-label': label, 'aria-orientation': rail ? 'vertical' : undefined, onKeydown: move },
    tabs.map(t => h('button', {
      key: t.value, type: 'button', role: 'tab', id: `${id}-${t.value}`,
      class: cx('o-tab', t.value === current && 'selected', t.value === overflow?.[0] && 'h-secondary'),
      'aria-selected': t.value === current ? 'true' : 'false', title: rail ? t.label : undefined,
      tabindex: t.value === current ? '0' : '-1', disabled: !!t.disabled, onClick: () => pick(t.value)
    }, rail ? Icon({ name: viewIcons[t.value] ?? t.icon, size: 17 }) : Icon({ name: t.icon }), h('span', null, t.label))))
  // A restored or host-selected view may be below the fold in a short IDE window.
  if (rail) queueMicrotask(() => {
    const active = document.getElementById(`${id}-${current}`)
    const group = active?.parentElement
    if (active && group && group.dataset.active !== current) {
      group.dataset.active = current
      active.scrollIntoView({ block: 'nearest' })
    }
  })
  return h('div', { class: cx('o-tabs', rail && 'd-shell-tabs') },
    rail ? h('nav', { class: 'h-rail', 'aria-label': label }, railBrand(), list) : list,
    selected ? h('div', { key: selected.value, class: 'o-tabpanel o-stack g-md ai-auto', role: 'tabpanel', 'aria-labelledby': `${id}-${selected.value}` }, selected.children) : null)
}

export const ShellTabs = Tabs

// ---------------------------------------------------------------------------
// Data

const MAXH: Record<string, string | undefined> = { sm: '180px', md: '320px', lg: '480px', none: undefined }
type RelativeCell = { type: 'relative'; at: number; format?: 'long' | 'short' | 'duration' }
type Cell = string | number | boolean | null | RelativeCell
type Column = { key: string; label: string; align?: 'start' | 'center' | 'end'; width?: string; minWidth?: string; hideBelow?: 'sm' | 'md'; sortable?: boolean }
type Sort = { column: string; direction: 'asc' | 'desc' }
type TableProps = {
  label: string; columns: readonly Column[]; rows: readonly { key: string; cells: Record<string, Cell>; disabled?: boolean }[]; sort?: Sort
  selectionMode?: 'none' | 'single' | 'multiple'; selected?: readonly string[]; defaultSelected?: readonly string[]; hasMore?: boolean; loading?: boolean
  emptyText?: string; maxHeight?: 'sm' | 'md' | 'lg' | 'none'; onSortChange?: (s: Sort) => void; onSelectionChange?: (s: { keys: string[] }) => void
  onRowAction?: (r: { key: string }) => void; onLoadMore?: () => void
}
function cellText(v: Cell): string {
  if (v === null || v === undefined) return '—'
  if (typeof v === 'boolean') return v ? '✓' : '—'
  if (typeof v === 'number') return Number.isFinite(v) ? v.toLocaleString(env.locale) : String(v)
  if (typeof v === 'object') { tick(); return relative(v.at, v.format ?? 'short') }
  return v
}
const loadedAt = new Map<string, number>()
export function Table(p: TableProps) {
  const mode = p.selectionMode ?? 'none'
  const [mine, setMine] = state<readonly string[]>('table:' + p.label, p.defaultSelected ?? [])
  const selected = new Set(p.selected ?? mine)
  const choose = (key: string) => {
    if (mode === 'none') return
    const keys = mode === 'multiple' ? (selected.has(key) ? [...selected].filter(k => k !== key) : [...selected, key]) : [key]
    if (!p.selected) setMine(keys)
    p.onSelectionChange?.({ keys })
  }
  const interactive = mode !== 'none' || !!p.onRowAction
  const sortBy = (c: Column) => {
    if (!c.sortable || !p.onSortChange) return
    p.onSortChange(p.sort?.column === c.key ? { column: c.key, direction: p.sort.direction === 'asc' ? 'desc' : 'asc' } : { column: c.key, direction: 'asc' })
  }
  const onKey = (key: string) => (e: KeyboardEvent) => {
    const row = e.currentTarget as HTMLElement
    if (e.key === 'Enter') { e.preventDefault(); p.onRowAction?.({ key }) }
    else if (e.key === ' ') { e.preventDefault(); choose(key) }
    else if (e.key === 'ArrowDown') { e.preventDefault(); (row.nextElementSibling as HTMLElement | null)?.focus() }
    else if (e.key === 'ArrowUp') { e.preventDefault(); (row.previousElementSibling as HTMLElement | null)?.focus() }
  }
  const onScroll = (e: Event) => {
    const el = e.currentTarget as HTMLElement
    if (p.hasMore && p.onLoadMore && el.scrollTop + el.clientHeight > el.scrollHeight - 48 && loadedAt.get(p.label) !== p.rows.length) { loadedAt.set(p.label, p.rows.length); p.onLoadMore() }
  }
  const colClass = (c: Column) => cx(c.align && `al-${c.align}`, c.hideBelow && `hide-${c.hideBelow}`, c.width && `w-col-${c.width}`, c.minWidth && `min-${c.minWidth}`)
  return h('div', { class: 'o-table-wrap' },
    h('div', { class: 'o-table-scroll', style: { 'max-height': MAXH[p.maxHeight ?? 'md'] }, onScroll },
      h('table', { class: cx('o-table', interactive && 'interactive'), 'aria-label': p.label, role: mode !== 'none' ? 'grid' : undefined, 'aria-multiselectable': mode === 'multiple' ? 'true' : undefined },
        h('thead', null, h('tr', null, p.columns.map(c => {
          const sorted = p.sort?.column === c.key ? p.sort.direction : undefined
          return h('th', { key: c.key, class: colClass(c), 'aria-sort': sorted ? (sorted === 'asc' ? 'ascending' : 'descending') : undefined, scope: 'col' },
            c.sortable && p.onSortChange
              ? h('button', { type: 'button', class: 'o-sort', onClick: () => sortBy(c) }, c.label, h('span', { class: 'o-sort-mark', 'aria-hidden': 'true' }, sorted === 'asc' ? '▲' : sorted === 'desc' ? '▼' : ''))
              : c.label)
        }))),
        h('tbody', null,
          p.rows.map(r => h('tr', {
            key: r.key, class: cx(selected.has(r.key) && 'selected', r.disabled && 'disabled'), 'aria-selected': mode !== 'none' ? String(selected.has(r.key)) : undefined,
            tabindex: interactive && !r.disabled ? '0' : undefined,
            onClick: interactive && !r.disabled ? () => choose(r.key) : undefined,
            onDblclick: p.onRowAction && !r.disabled ? () => p.onRowAction!({ key: r.key }) : undefined,
            onKeydown: interactive && !r.disabled ? onKey(r.key) : undefined
          }, p.columns.map(c => { const text = cellText(r.cells[c.key] ?? null); return h('td', { key: c.key, class: colClass(c), title: text.length > 24 ? text : undefined }, text) }))),
          !p.rows.length ? h('tr', { key: '__empty', class: 'empty' }, h('td', { colspan: p.columns.length }, p.loading ? Skeleton({ lines: 3, label: 'Loading rows' }) : (p.emptyText ?? 'No rows.'))) : null))))
}

type TreeItem = { key: string; label: string; description?: string; icon?: string; disabled?: boolean; hasChildren?: boolean; children?: readonly TreeItem[] }
type TreeProps = {
  label: string; items: readonly TreeItem[]; selected?: string; defaultSelected?: string; expanded?: readonly string[]; defaultExpanded?: readonly string[]
  maxHeight?: 'sm' | 'md' | 'lg' | 'none'; onSelect?: (i: { key: string }) => void; onToggle?: (i: { key: string; expanded: boolean }) => void; onAction?: (i: { key: string }) => void
}
export function Tree(p: TreeProps) {
  const [openMine, setOpen] = state<readonly string[]>('tree-open:' + p.label, p.defaultExpanded ?? [])
  const [pickMine, setPick] = state<string | undefined>('tree-pick:' + p.label, p.defaultSelected)
  const open = new Set(p.expanded ?? openMine)
  const picked = p.selected ?? pickMine
  const toggle = (key: string, to: boolean) => {
    if (!p.expanded) setOpen(to ? [...open, key] : [...open].filter(k => k !== key))
    p.onToggle?.({ key, expanded: to })
  }
  const pick = (key: string) => { if (p.selected === undefined) setPick(key); p.onSelect?.({ key }) }
  const rows: VNode[] = []
  const walk = (items: readonly TreeItem[], depth: number) => {
    for (const it of items) {
      const parent = !!(it.children?.length || it.hasChildren)
      const isOpen = parent && open.has(it.key)
      rows.push(h('div', {
        key: it.key, role: 'treeitem', class: cx('o-tree-row', picked === it.key && 'selected', it.disabled && 'disabled'), style: { 'padding-left': `${4 + depth * 14}px` },
        tabindex: picked === it.key || (!picked && depth === 0 && rows.length === 0) ? '0' : '-1', 'aria-level': depth + 1, 'aria-expanded': parent ? String(isOpen) : undefined, 'aria-selected': String(picked === it.key),
        onClick: () => { if (!it.disabled) pick(it.key) }, onDblclick: () => { if (!it.disabled) p.onAction?.({ key: it.key }) },
        onKeydown: (e: KeyboardEvent) => {
          const row = e.currentTarget as HTMLElement
          if (e.key === 'Enter') { e.preventDefault(); p.onAction?.({ key: it.key }) }
          else if (e.key === 'ArrowRight' && parent && !isOpen) { e.preventDefault(); toggle(it.key, true) }
          else if (e.key === 'ArrowLeft' && isOpen) { e.preventDefault(); toggle(it.key, false) }
          else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
            e.preventDefault()
            const next = (e.key === 'ArrowDown' ? row.nextElementSibling : row.previousElementSibling) as HTMLElement | null
            if (next?.dataset.key) { pick(next.dataset.key); next.focus() }
          }
        },
        'data-key': it.key
      },
        parent ? h('button', { type: 'button', class: cx('o-tree-twisty', isOpen && 'open'), tabindex: '-1', 'aria-label': isOpen ? 'Collapse' : 'Expand', onClick: (e: Event) => { e.stopPropagation(); toggle(it.key, !isOpen) } }, Icon({ name: 'next', size: 12 })) : h('span', { class: 'o-tree-twisty spacer' }),
        Icon({ name: it.icon }), h('span', { class: 'o-tree-label' }, it.label), it.description ? h('span', { class: 'o-tree-desc' }, it.description) : null))
      if (isOpen) {
        if (it.children?.length) walk(it.children, depth + 1)
        else rows.push(h('div', { key: it.key + '\u0000loading', class: 'o-tree-row o-muted', style: { 'padding-left': `${18 + (depth + 1) * 14}px` } }, 'Loading…'))
      }
    }
  }
  walk(p.items, 0)
  return h('div', { class: 'o-tree', role: 'tree', 'aria-label': p.label, style: { 'max-height': MAXH[p.maxHeight ?? 'none'] } }, rows)
}

export function CodeView({ code, language, label, lineNumbers, wrap, maxHeight }: { code: string; language?: string; label?: string; lineNumbers?: boolean; wrap?: boolean; maxHeight?: 'sm' | 'md' | 'lg' | 'none' }) {
  const text = lineNumbers ? code.split('\n').map((l, i) => `${String(i + 1).padStart(3)}  ${l}`).join('\n') : code
  const pieces = language === 'json' && !lineNumbers ? text.split(/("(?:\\.|[^"\\])*"(?=\s*:)|"(?:\\.|[^"\\])*"|\b(?:true|false|null)\b|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|[{}:,[\]])/g).map((part,i,parts)=> i%2 ? h('span',{class: 'd-json-'+(part.startsWith('"') ? /^\s*$/.test(parts[i+1]??'') && parts[i+2]===':'?'key':'string' : /^[{}:,[\]]$/.test(part)?'punct':/^(true|false|null)$/.test(part)?'bool':'number')},part):part) : text
  return h('pre', { class: cx('o-code', 'block', 'o-codeview', wrap && 'wrap'), 'aria-label': label, tabindex: '0', style: { 'max-height': MAXH[maxHeight ?? 'none'] } }, h('code', null, pieces))
}
export function Image({ src, alt, size = 'md', fit = 'contain', rounded }: { src: string; alt: string; size?: string; fit?: string; rounded?: boolean }) {
  return h('img', { class: cx('o-image', `sz-${size}`, rounded && 'rounded'), src: new URL(`../../${src}`, location.href).href, alt, style: { 'object-fit': fit } })
}
export function KeyValue({ label, items }: { label?: string; items: readonly { label: string; value: string | number | boolean | null; tone?: Tone; code?: boolean }[] }) {
  return h('dl', { class: 'o-kv', 'aria-label': label }, items.map((it, i) => [
    h('dt', { key: `k${i}`, class: 'o-muted' }, it.label),
    h('dd', { key: `v${i}`, class: cx(it.tone && `t-${it.tone}`, it.code && 'mono') }, it.value === null ? '—' : typeof it.value === 'boolean' ? (it.value ? 'Yes' : 'No') : typeof it.value === 'number' ? it.value.toLocaleString(env.locale) : it.value)
  ]))
}
