// `rmq.topology`: exchanges, bindings and queues for the Topology tab. Read only.
import type { OrcaWorkerApi } from 'orca/worker'
import '../protocol-admin'
import { listBindings, listTopologyExchanges, listTopologyQueues } from '../client'
import { normalizeTopology } from '../topology-model'
import type { HandlerDeps } from './index'

export function registerTopology(orca: OrcaWorkerApi, deps: Pick<HandlerDeps, 'connection'>): void {
  orca.panels.handle('rmq.topology', async input => {
    const asked = input?.vhost
    if (asked !== undefined && typeof asked !== 'string') {
      throw Object.assign(new Error('vhost must be a string.'), { code: 'invalid_params' as const })
    }
    const { config, password } = await deps.connection()
    // No vhost given: the configured one, else every vhost.
    const vhost = asked || config.vhost || undefined
    const [exchanges, bindings, queues] = await Promise.all([
      listTopologyExchanges(config, password, vhost),
      listBindings(config, password, vhost),
      listTopologyQueues(config, password, vhost)
    ])
    return normalizeTopology({ exchanges, bindings, queues }, vhost ?? null, Date.now())
  })
}
