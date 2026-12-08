import { atom, read, update, plugin, Button } from 'orca'
import type { PeekResult } from '../actions'
import { editorContent, messageTitle } from '../message-editor'
import { Badge, KitBox } from './kit'
import { hasIde } from './ide'
import { run, StatusLine, isBusy } from './common'

const comparing = atom<Record<string, number | undefined>>({})
export function resetMessageCompare(target: string) {
  update(comparing, all => ({ ...all, [target]: undefined }))
}
const statusId = (target: string) => 'editor:' + target
const runEditor = (target: string, request: () => Promise<unknown>) => run(statusId(target), async () => {
  try { return await request() } catch { throw new Error('Could not open the editor.') }
}, () => ({}))

export function MessageEditorStatus({ target }: { target: string }) {
  return hasIde('openMessage') || hasIde('diffMessages') ? <StatusLine id={statusId(target)}/> : null
}

export function MessageOpen({ target, queue, result, index }: { target: string; queue: string; result: PeekResult; index: number }) {
  const open = hasIde('openMessage'), diff = hasIde('diffMessages')
  if (!open && !diff) return null
  const marked = read(comparing)[target]
  const message = result.messages[index]
  const busy = isBusy(statusId(target))
  const compare = () => {
    if (marked === index) resetMessageCompare(target)
    else if (marked === undefined) update(comparing, all => ({ ...all, [target]: index }))
    else {
      const left = editorContent(result.messages[marked]), right = editorContent(message)
      resetMessageCompare(target)
      return runEditor(target, () => plugin.request('ide.diffMessages', {
        left: { title: messageTitle(queue, marked, result.messages[marked]), content: left.content },
        right: { title: messageTitle(queue, index, message), content: right.content },
        language: left.language === 'json' && right.language === 'json' ? 'json' : 'text'
      }))
    }
  }
  return <KitBox className="d-message-editor" direction="row" gap="xs" wrap align="center">
    {open && <Button size="sm" variant="ghost" disabled={busy} onPress={() => runEditor(target, () => plugin.request('ide.openMessage', { title: messageTitle(queue, index, message), ...editorContent(message) }))}>Open in editor</Button>}
    {diff && marked === index && <Badge tone="accent">Comparing</Badge>}
    {diff && <Button size="sm" variant="ghost" disabled={busy} onPress={compare}>{marked === index ? 'Cancel' : marked === undefined ? 'Compare' : 'Compare with #' + (marked + 1)}</Button>}
  </KitBox>
}
