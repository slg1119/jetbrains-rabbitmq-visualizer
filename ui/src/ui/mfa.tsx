import { atom, read, set, update, plugin, h, Button, Input, Row, Text } from 'orca'
import type { MfaRequired } from '../protocol-sqs'
import { Button as KitButton, KitBox } from './kit'

declare module 'orca' {
  interface PluginPanelEvents {
    'rmq.mfaRequired': MfaRequired
  }
}

const prompts = atom<MfaRequired[]>([])
const code = atom('')
const sending = atom(false)
const failed = atom(false)

export function setupMfa() {
  return plugin.on('rmq.mfaRequired', prompt => {
    if (!prompt || typeof prompt.requestId !== 'string' || typeof prompt.profile !== 'string') return
    update(prompts, queue => queue.some(item => item.requestId === prompt.requestId) ? queue : [...queue, prompt])
  })
}

const validCode = (value: string) => /^[0-9]{6}$/.test(value)

async function answer(prompt: MfaRequired, value: string | null) {
  if (read(sending) || read(prompts)[0]?.requestId !== prompt.requestId || (value !== null && !validCode(value))) return
  set(sending, true)
  set(failed, false)
  set(code, '')
  try {
    await plugin.request('rmq.mfaCode', { requestId: prompt.requestId, code: value })
    update(prompts, queue => queue.slice(1))
  } catch {
    set(failed, true)
  } finally {
    set(sending, false)
  }
}

export function MfaPrompt() {
  const prompt = read(prompts)[0]
  if (!prompt) return null
  const value = read(code)
  const busy = read(sending)
  const cancel = () => answer(prompt, null)
  const form = <KitBox className="f1-form" gap="md">
    <Text weight="semibold">Enter AWS MFA code</Text>
    <Text muted>{prompt.profile}</Text>
    <Input label="MFA code" type="password" maxLength={6} value={value} disabled={busy} onChange={v=>set(code, v.replace(/[^0-9]/g, '').slice(0, 6))} onSubmit={()=>answer(prompt, value)}/>
    {read(failed) && <Text tone="danger">Could not send the MFA response. Try again.</Text>}
    <Row justify="end" gap="sm">
      <Button variant="ghost" disabled={busy} onPress={cancel}>Cancel MFA</Button>
      <KitButton variant="primary" disabled={busy || !validCode(value)} onPress={()=>answer(prompt, value)}>Submit code</KitButton>
    </Row>
  </KitBox>
  if (typeof HTMLDialogElement === 'undefined') return form
  // A mount host owns its children in the frame. Mount a leaf so the form is
  // still rendered and updated while the native modal stays open.
  const opener = h('span', {
    hidden: true,
    mount: (el: HTMLElement) => {
      const dialog = el.closest('dialog')!
      dialog.showModal()
      return () => dialog.close()
    }
  })
  return h('dialog', {
    key: prompt.requestId, class: 'f1-mfa-dialog', 'aria-label': 'Enter AWS MFA code',
    onCancel: (event: Event) => { event.preventDefault(); void cancel() }
  }, opener, form)
}
