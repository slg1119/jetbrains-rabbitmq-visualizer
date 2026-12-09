import { fetchRaw, getQueue, listQueueBindings, listExchanges, publish, publishRaw, getMessages, purgeQueue, deleteQueue, declareQueue } from '../client'
import { queueDetail } from '../console-model'
import type { Config } from '../model'
import { RABBIT_CAPABILITIES, type BrokerProvider } from './provider'

export function rabbitProvider(config: Config, password: string): BrokerProvider {
  return {
    kind: 'rabbitmq',
    capabilities: RABBIT_CAPABILITIES,
    fetchRaw: () => fetchRaw(config, password),
    async queueDetail(vhost, name) {
      const [row, bindings] = await Promise.all([getQueue(config, password, vhost, name), listQueueBindings(config, password, vhost, name)])
      const detail = queueDetail(row, bindings)
      const types = detail.bindings.some(b => b.source) ? await listExchanges(config, password).catch(() => []) : []
      const sourceTypes = Object.fromEntries(types.filter(x => x.vhost === vhost).map(x => [String(x.name), String(x.type)]))
      return { ...detail, sourceTypes }
    },
    publish: input => input.rawProperties
      ? publishRaw(config, password, input.vhost, input.exchange ?? '', input.routingKey, input.rawProperties, input.payload, input.payloadEncoding ?? 'string')
      : publish(config, password, input),
    getMessages: (vhost, queue, count, requeue) => getMessages(config, password, vhost, queue, count, requeue),
    purgeQueue: (vhost, queue) => purgeQueue(config, password, vhost, queue),
    deleteQueue: (vhost, queue, opts) => deleteQueue(config, password, vhost, queue, opts),
    declareQueue: (vhost, name, opts) => declareQueue(config, password, vhost, name, opts)
  }
}
