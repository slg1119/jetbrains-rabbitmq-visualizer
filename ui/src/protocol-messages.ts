// Panel ↔ worker requests for redrive and message search; merges into src/protocol.ts's PluginRequests.
import type { PeekResult } from './actions'
import type { RedriveRequest, RedriveResult, RedriveTargetsRequest, RedriveTargets, SearchFetchRequest } from './message-tools'
declare module 'orca' {
  interface PluginRequests {
    /** Moves messages from one queue to another (DLQ → source). Refused with `not_permitted` when readOnly. */
    'rmq.redrive': { input: RedriveRequest; output: RedriveResult }
    /** The vhost's other queues and the detected redrive target of a DLQ. Read only. */
    'rmq.redriveTargets': { input: RedriveTargetsRequest; output: RedriveTargets }
    /** Get up to 500 messages with requeue, payloads trimmed to fit one answer. Refused when readOnly. */
    'rmq.searchFetch': { input: SearchFetchRequest; output: PeekResult }
  }
}
export {}
