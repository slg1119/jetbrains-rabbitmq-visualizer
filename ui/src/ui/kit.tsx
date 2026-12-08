// Design D components. The frame supplies styling and SVG; the catalog fallback
// keeps the same content and interactions available in orca/testing.
import * as orca from 'orca'
import { atom, read, set, Box, Row, Text, IconButton, Button as CatalogButton, Badge as CatalogBadge, type OrcaNode } from 'orca'
import { smoothPath } from './chart-path'

export type KitTone = 'neutral' | 'accent' | 'success' | 'warning' | 'danger'
type Press = () => unknown
type LayoutProps = Parameters<typeof Box>[0] & { className?: string; tooltip?: string; onRowPress?: Press; onMenuDismiss?: Press }
type ChartProps = { width: number; height: number; paths: { line: string; area?: string; tone: KitTone }[]; label: string; compact?: boolean; endpoint?:boolean }
const frame = orca as unknown as { KitBox?: (props: LayoutProps) => OrcaNode; ChartSvg?: (props: ChartProps) => OrcaNode }
export const KitBox = frame.KitBox ?? (({ className: _, tooltip: _tooltip, onRowPress: _row, onMenuDismiss: _menu, ...props }: LayoutProps) => <Box {...props}/>)
function Chart(props: ChartProps) {
  return frame.ChartSvg ? <frame.ChartSvg {...props}/> : <Text size="xs" muted>{props.label}</Text>
}

export function SectionHeader({ title, aside }: { title: string; aside?: OrcaNode }) {
  return <KitBox className="d-section-header" direction="row" align="center" justify="between" gap="sm">
    <Text weight="medium" muted>{title}</Text>{typeof aside === 'string' || typeof aside === 'number' ? <Text muted size="xs">{aside}</Text> : aside}
  </KitBox>
}

export function Badge({ tone = 'neutral', children, tooltip }: { tone?: KitTone; children?: OrcaNode; tooltip?: string }) {
  return <KitBox className="d-badge" direction="row" tooltip={tooltip}><CatalogBadge tone={tone}>{children}</CatalogBadge></KitBox>
}

export function Button({ variant = 'secondary', size = 'sm', ...props }: Omit<Parameters<typeof CatalogButton>[0], 'variant'> & { variant?: 'primary' | 'secondary' | 'danger' }) {
  return <KitBox className={`d-button d-button-${variant}`} direction="row"><CatalogButton {...props} size={size} variant={variant === 'primary' ? 'solid' : 'ghost'} tone={variant === 'danger' ? 'danger' : props.tone}/></KitBox>
}

export function ListRow({ title, meta, badges, trailing, onPress }: { title: string; meta?: OrcaNode; badges?: OrcaNode; trailing?: OrcaNode; onPress?: Press }) {
  return <KitBox className={`d-list-row${onPress ? ' clickable' : ''}`} onRowPress={onPress} direction="row" gap="md" align="center">
    <KitBox grow className="d-list-main" gap="none">
      <KitBox className="d-list-title" direction="row" align="center" gap="xs">
        {onPress ? <CatalogButton variant="ghost" onPress={onPress}>{title}</CatalogButton> : <Text weight="medium" truncate>{title}</Text>}
        {badges}
      </KitBox>
      {meta != null && <Text muted size="xs">{meta}</Text>}
    </KitBox>
    {trailing != null && <KitBox className="d-list-trailing" direction="row" align="center" gap="md">{trailing}</KitBox>}
  </KitBox>
}

export function Spark({ values, tone = 'neutral' }: { values: number[]; tone?: KitTone }) {
  return <Chart width={56} height={18} compact label={values.length ? 'Queue trend' : 'No trend samples'} paths={[{ ...smoothPath(values, 56, 18), area: undefined, tone }]}/>
}

export type ChartSeries = { label: string; values: number[]; tone: KitTone }
export function AreaChart({ series, height = 100, axis, endpoint }: { series: ChartSeries[]; height?: number; axis?: string[]; endpoint?:boolean }) {
  const values = series.flatMap(s => s.values)
  const min = values.length ? Math.min(...values) : 0
  const max = values.length ? Math.max(...values) : 0
  const pad = (max - min) * .1
  const bounds = { min: Math.max(0, min - pad), max: max + pad }
  return <KitBox className="d-area-chart" gap="xs">
    <Row wrap gap="md">{series.map(s => <KitBox className={`d-chart-legend d-chart-tone-${s.tone}`} direction="row" align="center" gap="xs"><Text size="xs">{s.label}</Text></KitBox>)}</Row>
    <Chart width={400} height={height} endpoint={endpoint} label={series.map(s => s.label).join(' / ') + ' trend'} paths={series.map((s, i) => {
      const p = smoothPath(s.values, 400, height, bounds)
      return { line: p.line, area: i === 0 ? p.area : undefined, tone: s.tone }
    })}/>
    {axis?.length ? <Row justify="between" gap="xs">{axis.map(t => <Text muted size="xs">{t}</Text>)}</Row> : null}
  </KitBox>
}

export type StatProps = { value: string | number; label: string }
export function Stat({ value, label }: StatProps) {
  return <KitBox className="d-stat" gap="none"><Text weight="semibold">{value}</Text><Text size="xs">{label}</Text></KitBox>
}

export function HeroCard({ status, headline, detail, stats, values }: { status: string; headline: string; detail: string; stats: StatProps[]; values: number[] }) {
  return <KitBox className="d-hero" gap="xs">
    <KitBox className="d-hero-status"><Text weight="semibold" size="sm">{status}</Text><KitBox grow/><Text size="xs">last hour</Text></KitBox>
    <KitBox className="d-hero-headline"><Text weight="semibold">{headline}</Text></KitBox>
    <KitBox className="d-hero-detail"><Text>{detail}</Text></KitBox>
    <KitBox className="d-hero-stats" direction="row" gap="lg" wrap>{stats.map(s => <Stat {...s}/>)}</KitBox>
    <KitBox className="d-hero-chart"><Chart width={400} height={46} label="Total messages trend" paths={[{ ...smoothPath(values, 400, 46), tone: 'neutral' }]}/></KitBox>
  </KitBox>
}

export function ActionRow({ tone, title, detail, action }: { tone: KitTone; title: string; detail: string; action: { label: string; primary?: boolean; onPress: Press } }) {
  return <KitBox className={`d-action-row d-chart-tone-${tone}`} direction="row" align="center" gap="md">
    <KitBox className="d-action-copy" grow gap="none"><Text weight="medium">{title}</Text><Text muted size="xs">{detail}</Text></KitBox>
    <Button variant={action.primary ? 'primary' : 'secondary'} onPress={action.onPress}>{action.label}</Button>
  </KitBox>
}

export type ChipOption<T extends string = string> = { value: T; label: string; count?: number }
export function Chip({ label, count, selected, onPress }: { label: string; count?: number; selected?: boolean; onPress: Press }) {
  return <KitBox className={`d-chip${selected ? ' selected' : ''}`} direction="row"><CatalogButton size="sm" variant={selected ? 'solid' : 'ghost'} onPress={onPress}>{label}{count != null ? ` ${count}` : ''}</CatalogButton></KitBox>
}
export function ChipGroup<T extends string>({ options, value, onChange }: { options: readonly ChipOption<T>[]; value: T; onChange: (value: T) => unknown }) {
  return <Row gap="xs" wrap>{options.map(o => <Chip label={o.label} count={o.count} selected={o.value === value} onPress={() => onChange(o.value)}/>)}</Row>
}

export type MenuItem = { label: string; onPress: Press; checked?: boolean; disabled?: boolean; tone?: KitTone }
const activeMenu = atom<string | null>(null)
export function MenuButton({ label, icon, id, items, accessibleLabel, disabled }: { label?: string; icon?: string; id?: string; items: MenuItem[]; accessibleLabel?: string; disabled?: boolean }) {
  const title = label ?? (icon === 'more' ? '⋯' : icon) ?? '⋯'
  const key = id ?? title
  const open = read(activeMenu) === key
  return <KitBox className="d-menu" onMenuDismiss={open ? () => set(activeMenu, null) : undefined}>
    {icon && !label ? <IconButton icon={icon as Parameters<typeof IconButton>[0]['icon']} label={accessibleLabel ?? title} size="sm" disabled={disabled} onPress={() => set(activeMenu, open ? null : key)}/> : <CatalogButton size="sm" variant="ghost" disabled={disabled} tooltip={accessibleLabel} onPress={() => set(activeMenu, open ? null : key)}>{title}</CatalogButton>}
    {open && <KitBox className="d-menu-popup" gap="none">
      {items.map(item => <CatalogButton variant="ghost" size="sm" icon={item.checked ? 'check' : undefined} disabled={item.disabled} tone={item.tone} onPress={() => { set(activeMenu, null); return item.onPress() }}>{item.label}</CatalogButton>)}
    </KitBox>}
  </KitBox>
}

export function QueueActionRow({actions}: {actions: {label:string; variant?: 'primary'|'secondary'|'danger'; onPress: Press}[]}) {
  return <KitBox className="d-queue-actions" direction="row" wrap gap="xs">{actions.map(action=><Button variant={action.variant} onPress={action.onPress}>{action.label}</Button>)}</KitBox>
}
