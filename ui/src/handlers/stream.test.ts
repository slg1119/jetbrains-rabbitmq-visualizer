import { assert, mockHost, mountWorker, test } from 'orca/testing'
import * as main from '../worker'

test('rmq.streamBrowse refuses a non-stream queue before connecting to AMQP', async () => {
  const original = globalThis.fetch
  const calls: string[] = []
  globalThis.fetch = async input => {
    const url = String(input)
    calls.push(url)
    return new Response(JSON.stringify(url.endsWith('/api/queues/%2F/orders') ? { name: 'orders', type: 'classic' } : url.includes('/api/overview') ? {} : []))
  }
  try {
    const worker = await mountWorker(main, { host: mockHost({ settings: { readOnly: true } }) })
    try {
      await assert.rejects(() => worker.request('rmq.streamBrowse', { vhost: '/', queue: 'orders', offset: 'first' }), /only supported for stream queues/)
      assert.ok(calls.some(url => url.endsWith('/api/queues/%2F/orders')))
      await assert.rejects(() => worker.request('rmq.streamBrowse', { vhost: '/', queue: 'orders', offset: -1 }), /offset must/)
    } finally { await worker.deactivate() }
  } finally { globalThis.fetch = original }
})
