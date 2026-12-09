// User-initiated queue move, sharing redrive's guarded transfer implementation.
import type { OrcaWorkerApi } from 'orca/worker'
import '../protocol-replay'
import { parseRedriveCount, type RedriveCount } from '../message-tools'
import { redrive } from './redrive'
import { unsupported } from '../broker/provider'
import type { HandlerDeps } from './index'

const invalid = (message: string) => Object.assign(new Error(message), { code: 'invalid_params' as const })

export function registerMove(orca: OrcaWorkerApi, deps: HandlerDeps): void {
  orca.panels.handle('rmq.moveMessages', (input, context) => {
    const { vhost, source, destination, destinationVhost } = input ?? {}
    if (typeof vhost !== 'string' || typeof source !== 'string' || !source.trim() ||
        typeof destination !== 'string' || !destination.trim() ||
        (destinationVhost !== undefined && typeof destinationVhost !== 'string'))
      throw invalid('vhost, source and destination queues are required.')
    const count: RedriveCount | null = input.count === 'all' ? 'all' :
      input.count === undefined ? 1 : typeof input.count === 'number' ? parseRedriveCount(String(input.count)) : null
    if (count === null) throw invalid('count must be "all" or a whole number 1–10000.')
    if (source === destination && (destinationVhost ?? vhost) === vhost) throw invalid('Source and target are the same queue.')
    return deps.mutate('Move messages', (config, password, provider) => {
      if (provider.kind === 'sqs') throw unsupported('sqs', 'Moving messages')
      return redrive(config, password, { vhost, destinationVhost, from: source, to: destination, count, stripXDeath: false, signal: context?.signal }, deps.timing)
    })
  })
}
