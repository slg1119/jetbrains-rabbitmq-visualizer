import { assert, test } from 'orca/testing'
import { editorContent, messageTitle } from './message-editor'
import type { PeekMessage } from './actions'

const message = (payload: string, over: Partial<PeekMessage> = {}): PeekMessage => ({
  payload, encoding: 'string', bytes: payload.length, redelivered: false, exchange: '', routingKey: 'fictional', properties: {}, remaining: 0, ...over
})

test('editor content formats JSON including primitives and preserves text and base64', () => {
  assert.deepEqual(editorContent(message('{"x":1}')), { content: '{\n  "x": 1\n}', language: 'json' })
  assert.deepEqual(editorContent(message('null')), { content: 'null', language: 'json' })
  assert.deepEqual(editorContent(message(' plain text\n')), { content: ' plain text\n', language: 'text' })
  assert.deepEqual(editorContent(message('1234', { encoding: 'base64' })), { content: '1234', language: 'text' })
})

test('message titles use the original position and optional string id, capped at 120 characters', () => {
  assert.equal(messageTitle('fictional', 0, message('')), 'fictional #1')
  assert.equal(messageTitle('fictional', 1, message('', { properties: { message_id: 'demo-123' } })), 'fictional #2 demo-123')
  assert.equal(messageTitle('fictional', 1, message('', { properties: { message_id: '' } })), 'fictional #2')
  assert.equal(messageTitle('fictional', 1, message('', { properties: { message_id: 123 } })), 'fictional #2')
  assert.equal(messageTitle('fictional', 1, message('', { properties: { message_id: 'x'.repeat(200) } })).length, 120)
})
