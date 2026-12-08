import type { PeekMessage } from './actions'

export function editorContent(message: PeekMessage): { content: string; language: 'json' | 'text' } {
  if (message.encoding === 'string') {
    try { return { content: JSON.stringify(JSON.parse(message.payload), null, 2), language: 'json' } }
    catch { /* Keep non-JSON payloads unchanged. */ }
  }
  return { content: message.payload, language: 'text' }
}

export function messageTitle(queue: string, index: number, message: PeekMessage): string {
  const id = message.properties.message_id
  return (queue + ' #' + (index + 1) + (typeof id === 'string' && id.length ? ' ' + id : '')).slice(0, 120)
}
