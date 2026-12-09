import type { SqsQueueInfo } from './protocol-sqs'
// Pure normalization of Management API monitoring data.
type Raw = Record<string, unknown>
const obj = (v: unknown): Raw => v && typeof v === 'object' && !Array.isArray(v) ? v as Raw : {}
const str = (v: unknown) => typeof v === 'string' ? v : ''
const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : 0
const bool = (v: unknown) => v === true
const rate = (r: Raw, key: string) => num(obj(obj(r.message_stats)[key + '_details']).rate)
export const connectionRow = (r: Raw) => ({
  name: str(r.name), user: str(r.user), vhost: str(r.vhost),
  peer: [str(r.peer_host), num(r.peer_port)].filter(Boolean).join(':'),
  client: str(obj(r.client_properties).connection_name) || str(obj(r.client_properties).product),
  state: str(r.state), channels: num(r.channels), protocol: str(r.protocol),
  recvRate: num(obj(r.recv_oct_details).rate), sendRate: num(obj(r.send_oct_details).rate), connectedAt: num(r.connected_at), idleSince: str(r.idle_since)
})
export const channelRow = (r: Raw) => ({
  name: str(r.name), user: str(r.user), vhost: str(r.vhost), connection: str(obj(r.connection_details).name),
  state: str(r.state), consumers: num(r.consumer_count), prefetch: num(r.prefetch_count),
  unacked: num(r.messages_unacknowledged), publishRate: rate(r,'publish'), deliverRate: rate(r,'deliver_get'), ackRate: rate(r,'ack')
})
export const exchangeRow = (r: Raw) => ({
  name: str(r.name), vhost: str(r.vhost), type: str(r.type), durable: bool(r.durable), autoDelete: bool(r.auto_delete),
  internal: bool(r.internal), inRate: rate(r,'publish_in'), outRate: rate(r,'publish_out'), arguments: obj(r.arguments)
})
export const vhostRow = (r: Raw) => ({name: str(r.name), messages: num(r.messages), ready: num(r.messages_ready), unacked: num(r.messages_unacknowledged)})
export const bindingRow = (r: Raw) => ({
  source: str(r.source), destination: str(r.destination), destinationType: str(r.destination_type), routingKey: str(r.routing_key), propertiesKey: str(r.properties_key), arguments: obj(r.arguments)
})
export const consumerRow = (r: Raw) => ({
  tag: str(r.consumer_tag), channel: str(obj(r.channel_details).name), ackRequired: bool(r.ack_required), prefetch: num(r.prefetch_count)
})
export const queueDetail = (r: Raw, bindings: Raw[]) => ({
  name: str(r.name), vhost: str(r.vhost), type: str(r.type), durable: bool(r.durable), autoDelete: bool(r.auto_delete),
  exclusive: bool(r.exclusive), state: str(r.state), node: str(r.node), arguments: obj(r.arguments),
  messages: num(r.messages), ready: num(r.messages_ready), unacked: num(r.messages_unacknowledged),
  consumers: num(r.consumers), consumerList: (Array.isArray(r.consumer_details) ? r.consumer_details : []).map(x => consumerRow(obj(x))),
  publishRate: rate(r,'publish'), deliverRate: rate(r,'deliver_get'), ackRate: rate(r,'ack'), redeliverRate: rate(r,'redeliver'),
  memory: num(r.memory), idleSince: str(r.idle_since), policy: str(r.policy), bindings: bindings.map(bindingRow)
})
export const exchangeDetail = (r: Raw, bindings: Raw[]) => ({...exchangeRow(r), bindings: bindings.map(bindingRow)})
export type ListRows = {
  connections: ReturnType<typeof connectionRow>[]
  channels: ReturnType<typeof channelRow>[]
  exchanges: ReturnType<typeof exchangeRow>[]
  vhosts: ReturnType<typeof vhostRow>[]
}
export type ListKind = keyof ListRows
export type ListResult = { [K in ListKind]: { kind: K; rows: ListRows[K] } }[ListKind]
export type QueueDetail = ReturnType<typeof queueDetail> & { sourceTypes?: Record<string,string>; /** SQS queue settings. */ sqs?: SqsQueueInfo }
export type ExchangeDetail = ReturnType<typeof exchangeDetail>
