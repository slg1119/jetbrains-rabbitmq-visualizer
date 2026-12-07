// Check scenarios for the Live tap section (src/ui/tap.tsx). Fictional demo-shop data only.
import type { CheckScenario } from 'orca/testing'
import { healthy } from './fixtures'
import { queueDetail } from './console-model'
import type { TapMessage } from './protocol-tap'
import { tapKey, type TapCheckSeed } from './ui/tap'

const ordersDetail = queueDetail({
  name: 'orders.created', vhost: '/', type: 'quorum', state: 'running', durable: true, messages: 812, messages_ready: 760, messages_unacknowledged: 52, consumers: 3,
  consumer_details: [{ consumer_tag: 'order-service-1', channel_details: { name: 'channel-1' }, ack_required: true, prefetch_count: 50 }]
}, [{ source: '', destination: 'orders.created', routing_key: 'orders.created' }, { source: 'shop.events', destination: 'orders.created', routing_key: 'order.created' }])
const base = Date.UTC(2026, 11, 4, 8, 41, 12)
const order = (seq: number, id: string, sku: string, total: number, redelivered = false): TapMessage => {
  const payload = JSON.stringify({ orderId: id, customer: { id: `cus_${1040 + seq}`, tier: seq % 3 ? 'silver' : 'gold' }, items: [{ sku, qty: 1, price: total }], total, currency: 'USD' })
  return {
    seq, ts: base + seq * 730, exchange: 'shop.events', routingKey: 'order.created', redelivered,
    properties: { content_type: 'application/json', delivery_mode: 2, message_id: id, headers: { 'x-trace-id': `4bf92f35a1c${seq % 10}` } },
    payload, payloadEncoding: 'string', bytes: new TextEncoder().encode(payload).length, truncated: false
  }
}
const feed = [
  order(1, 'ord_7f3k29', 'SKU-MUG-01', 14.9), order(2, 'ord_7f3k2a', 'SKU-CAP-RED', 19.5), order(3, 'ord_7f3k2b', 'SKU-TEE-BLK-M', 24),
  order(4, 'ord_7f3k2c', 'SKU-LAMP-02', 89, true), order(5, 'ord_7f3k2d', 'SKU-MUG-01', 14.9), order(6, 'ord_7f3k2e', 'SKU-SOCK-3P', 12.5)
].reverse()

const ordersKey = tapKey('queue', '/', 'orders.created')
const liveSeed: TapCheckSeed = {
  [ordersKey]: { open: true, view: { phase: 'live', tapId: 'ab12cd34', queue: 'orca.tap.ab12cd34', bindings: 1, messages: feed, received: 6 }, form: { selected: 6 } }
}
const queueView = { activeTab: 'queues', selectedQueue: { vhost: '/', name: 'orders.created' } }
const requests = { 'rmq.snapshot': () => healthy, 'rmq.queue': () => ordersDetail }

export const tapScenarios: Record<string, CheckScenario> = {
  'live-tap': { persisted: { plugin: { ...queueView, tapCheckSeed: liveSeed } }, requests },
  'live-tap-readonly': { settings: { readOnly: true }, persisted: { plugin: { ...queueView, tapCheckSeed: { [ordersKey]: { open: true } } } }, requests }
}
