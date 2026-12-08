// Shared bits of the management UI: per-control request status, inline status lines and the two-step confirm.
import { Button as KitButton } from './kit'
import { atom, read, set, update, Row, Stack, Text, Button, Callout } from 'orca'

export type Tone = 'success' | 'warning' | 'danger'
export type Status = { busy?: boolean; tone?: Tone; text?: string }

export const statuses = atom<Record<string, Status>>('actionStatus', {})
/** The armed two-step action (`purge:<target>`, ...); it normally disarms after 10 s or on navigation. */
const armed = atom<string | null>(null)
let armTimer: ReturnType<typeof setTimeout> | undefined

export const isArmed = (id: string) => read(armed) === id

export function arm(id: string, timeoutMs: number | null = 10_000) {
  clearTimeout(armTimer)
  set(armed, id)
  armTimer = timeoutMs === null ? undefined : setTimeout(() => set(armed, null), timeoutMs)
}
export function disarm() {
  clearTimeout(armTimer)
  armTimer = undefined
  if (read(armed) !== null) set(armed, null)
}
/** Stops the disarm timer when the panel run ends. */
export function disposeActions() {
  clearTimeout(armTimer)
  armTimer = undefined
}

export const setStatus = (id: string, status: Status) => update(statuses, all => ({ ...all, [id]: status }))
export const isBusy = (id: string) => !!read(statuses)[id]?.busy
const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e)) || 'Request failed'

/** Runs one request for a control; its outcome shows beside that control, and errors never escape. */
export async function run<T>(id: string, request: () => Promise<T>, done: (result: T) => Status): Promise<boolean> {
  if (read(statuses)[id]?.busy) return false
  setStatus(id, { busy: true })
  try {
    setStatus(id, done(await request()))
    return true
  } catch (e) {
    setStatus(id, { tone: 'danger', text: errorText(e) })
    return false
  }
}

export function StatusLine({ id }: { id: string }) {
  const s = read(statuses)[id]
  if (!s?.text) return null
  return s.tone === 'danger' ? <Callout tone="danger">{s.text}</Callout> : <Text tone={s.tone}>{s.text}</Text>
}

export function Problems({ items, tone = 'danger' }: { items: string[]; tone?: Tone }) {
  return items.length ? <Stack gap="xs">{items.map(t => <Text tone={tone} size="xs">{t}</Text>)}</Stack> : null
}

/** First press arms; the confirm button then sits right of Cancel, so a double click lands on Cancel. */
export function TwoStep({ id, label, confirm, icon, onConfirm, busy, disabled, primary, persistent }: { persistent?: boolean; primary?: boolean; id: string; label: string; confirm: string; icon?: 'delete' | 'close' | 'refresh'; onConfirm: () => void; busy?: boolean; disabled?: boolean }) {
  if (isArmed(id)) {
    return <Row wrap gap="sm">
      <Button variant="ghost" onPress={disarm}>Cancel</Button>
      <Button tone="danger" icon={icon} disabled={busy || disabled} onPress={() => { disarm(); onConfirm() }}>{confirm}</Button>
    </Row>
  }
  if (primary) return <KitButton variant="primary" icon={icon} disabled={busy || disabled} onPress={() => arm(id, persistent ? null : 10_000)}>{label}</KitButton>
  return <Button variant="outline" tone="danger" icon={icon} disabled={busy || disabled} onPress={() => arm(id, persistent ? null : 10_000)}>{label}</Button>
}
