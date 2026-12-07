// Worker handlers for the live tap (rmq.tap.*); src/handlers/index.ts registers them with one line.
// Starting a tap declares a queue, so it is refused while readOnly; poll and stop only touch the
// tap's own orca.tap.* queue and always work, so a tap can be cleaned up after readOnly comes on.
import type { OrcaWorkerApi } from 'orca/worker'
import type { Config } from '../model'
import '../protocol-tap'
import { ApiError } from '../client'
import { clientApi, defaultTapEngine, normalizeTarget, tapError, type TapEngine } from '../tap'

type Deps = { connection: () => Promise<{ config: Config; password: string; readOnly: boolean }> }

const KNOWN = ['not_permitted', 'unsupported', 'limit', 'not_found', 'invalid_params']

/** Management API errors in plain words; the tap's own coded errors pass through. */
export function tapFailure(action: string, error: unknown): Error {
  const code = (error as { code?: unknown } | null)?.code
  if (typeof code === 'string' && KNOWN.includes(code)) return error as Error
  if (error instanceof ApiError) {
    const s = error.status
    const hint = s === 404 ? 'not found' : s === 403 ? 'permission denied for this user (a tap needs configure, write and read on the vhost)' :
      s === 401 ? 'authentication failed' : s === 400 ? 'rejected by RabbitMQ' : s === null ? 'RabbitMQ is unreachable' : 'RabbitMQ returned an error'
    return Object.assign(new Error(`${action} failed: ${hint}. ${error.message}`), { code: s === 404 ? 'not_found' : s === 401 || s === 403 ? 'not_permitted' : 'action_failed' })
  }
  return error instanceof Error ? error : new Error(String(error))
}

const tapId = (input: unknown) => {
  const id = (input as { tapId?: unknown } | null)?.tapId
  if (typeof id !== 'string' || !id) throw tapError('invalid_params', 'tapId must be a non-empty string.')
  return id
}

export function registerTap(orca: OrcaWorkerApi, deps: Deps, engine: TapEngine = defaultTapEngine): void {
  orca.panels.handle('rmq.tap.start', async input => {
    const target = normalizeTarget(input)
    const { config, password, readOnly } = await deps.connection()
    if (readOnly) throw tapError('not_permitted', 'Live tap is disabled: the RabbitMQ Visualizer readOnly setting is on (a tap declares a temporary queue).')
    try { return await engine.start(target, clientApi(config, password)) }
    catch (error) { throw tapFailure('Live tap', error) }
  })
  orca.panels.handle('rmq.tap.poll', async input => {
    const id = tapId(input)
    const max = (input as { max?: unknown }).max
    try { return await engine.poll(id, typeof max === 'number' ? max : undefined) }
    catch (error) { throw tapFailure('Live tap poll', error) }
  })
  orca.panels.handle('rmq.tap.stop', async input => {
    try { return await engine.stop(tapId(input)) }
    catch (error) { throw tapFailure('Stopping the live tap', error) }
  })
  orca.panels.handle('rmq.tap.list', async () => engine.list())
}
