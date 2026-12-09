// Cluster health and DLQ summaries. The latter uses the guarded requeue-only peek path.
import type { OrcaWorkerApi } from 'orca/worker'
import type { Config } from '../model'
import type { DlqSummaryRequest } from '../protocol-cluster'
import { getMessages, listClusterNodes, listClusterQueues } from '../client'
import { clusterView, type ClusterView } from '../cluster-model'
import { summarizeDeaths, deathPreviews, type DeathSummary } from '../dlq-summary'
import { toPeek, type HandlerDeps } from './index'
import { requireCapability, type BrokerConnection, type BrokerProvider } from '../broker/provider'

export const DEFAULT_DLQ_SUMMARY_COUNT = 50
export const MAX_DLQ_SUMMARY_COUNT = 200

export async function readCluster(config: Config, password: string): Promise<ClusterView> {
  const [nodes, queues] = await Promise.all([listClusterNodes(config, password), listClusterQueues(config, password)])
  return clusterView(nodes, queues)
}

export async function readDlqSummary(config: Config, password: string, input: DlqSummaryRequest, previews = false): Promise<DeathSummary> {
  const count = typeof input.count === 'number' && Number.isFinite(input.count)
    ? Math.max(1, Math.min(MAX_DLQ_SUMMARY_COUNT, Math.floor(input.count))) : DEFAULT_DLQ_SUMMARY_COUNT
  // Bounded payload previews share the same requeued sample.
  const raw = await getMessages(config, password, input.vhost, input.queue, count, true, { max: MAX_DLQ_SUMMARY_COUNT, truncate: previews ? 180 : 1 })
  const messages=raw.map(toPeek)
  return previews ? {...summarizeDeaths(messages),...deathPreviews(messages)} : summarizeDeaths(messages)
}

export function registerCluster(orca: OrcaWorkerApi, deps: Pick<HandlerDeps, 'mutate'> & { connection: () => Promise<BrokerConnection> }): void {
  orca.panels.handle('rmq.cluster', async () => {
    const { config, password, provider } = await deps.connection()
    if (provider) requireCapability(provider, 'cluster', 'Cluster')
    return readCluster(config, password)
  })
  orca.panels.handle('rmq.dlqSummary', input => {
    if (typeof input?.vhost !== 'string' || typeof input?.queue !== 'string' || !input.queue.trim())
      throw Object.assign(new Error('vhost and a non-empty queue are required.'), { code: 'invalid_params' as const })
    return deps.mutate('Summarize dead-letter messages', (config, password, provider?: BrokerProvider) => {
      if (provider) requireCapability(provider, 'cluster', 'Cluster')
      return readDlqSummary(config, password, input, true)
    })
  })
}
