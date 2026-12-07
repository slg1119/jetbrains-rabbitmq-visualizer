// Panel ↔ worker requests for cluster health and dead-letter summaries.
import type { ClusterView } from './cluster-model'
import type { DeathSummary } from './dlq-summary'

export type DlqSummaryRequest = { vhost: string; queue: string; count?: number }

declare module 'orca' {
  interface PluginRequests {
    'rmq.cluster': { output: ClusterView }
    'rmq.dlqSummary': { input: DlqSummaryRequest; output: DeathSummary }
  }
}
