import type { Snapshot } from './model'
import type { ListKind, ListResult, QueueDetail, ExchangeDetail } from './console-model'
import type { PublishRequest, PublishResult, PeekRequest, PeekResult, PurgeRequest, DeleteQueueRequest, DeclareQueueRequest, CloseConnectionRequest, DeclareExchangeRequest, DeleteExchangeRequest, BindRequest, UnbindRequest, Ok } from './actions'
declare module 'orca' {
  interface PluginRequests {
    // Optional IDE host requests; unsupported hosts reject them.
    'ide.capabilities': { output: { capabilities: string[] } }
    'ide.findUsages': { input: { name: string }; output: unknown }
    'ide.openMessage': { input: { title: string; content: string; language: 'json' | 'text' }; output: unknown }
    'ide.diffMessages': { input: { left: { title: string; content: string }; right: { title: string; content: string }; language: 'json' | 'text' }; output: unknown }
    'rmq.list': { input: { kind: ListKind }; output: ListResult }
    'rmq.queue': { input: { vhost: string; name: string }; output: QueueDetail }
    'rmq.exchange': { input: { vhost: string; name: string }; output: ExchangeDetail }
    'rmq.snapshot': { output: Snapshot }
    'rmq.refresh': { output: Snapshot }
    // Management actions; each is refused with `not_permitted` while the readOnly setting is on.
    'rmq.publish': { input: PublishRequest; output: PublishResult }
    'rmq.peek': { input: PeekRequest; output: PeekResult }
    'rmq.purge': { input: PurgeRequest; output: Ok & { /** SQS: ms until the next purge is allowed. */ cooldownMs?: number } }
    'rmq.deleteQueue': { input: DeleteQueueRequest; output: Ok }
    'rmq.declareQueue': { input: DeclareQueueRequest; output: Ok }
    'rmq.closeConnection': { input: CloseConnectionRequest; output: Ok }
    'rmq.declareExchange': { input: DeclareExchangeRequest; output: Ok }
    'rmq.deleteExchange': { input: DeleteExchangeRequest; output: Ok }
    'rmq.bind': { input: BindRequest; output: Ok }
    'rmq.unbind': { input: UnbindRequest; output: Ok }
  }
  interface PluginPanelEvents {
    'rmq.updated': Snapshot
    'rmq.navigate': { tab: string; queue?: { vhost: string; name: string }; exchange?: { vhost: string; name: string } }
  }
}
