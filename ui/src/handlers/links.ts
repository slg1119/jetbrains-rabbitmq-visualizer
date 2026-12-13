// Management status only. Each plugin can be installed independently.
import type { OrcaWorkerApi } from 'orca/worker'
import { requireCapability, type BrokerConnection } from '../broker/provider'
import { ApiError, listFederationLinks, listShovelStatus } from '../client'
import { linkText as text, type FederationRow, type ShovelRow } from '../protocol-links'

type Raw = Record<string, unknown>

function hostname(uri: unknown): string | undefined {
  if (typeof uri !== 'string') return
  try { return new URL(uri).hostname || undefined }
  catch { return undefined }
}

function endpoint(row: Raw, side: 'src' | 'dest'): string | undefined {
  const queue = text(row[side + '_queue'])
  const exchange = row[side + '_exchange']
  const key = text(row[side + '_exchange_key'])
  const uri = row[side + '_uri']
  const hosts = (Array.isArray(uri) ? uri : [uri]).map(hostname).filter(Boolean).join(', ')
  const resource = queue ? `queue ${queue}` : typeof exchange === 'string'
    ? `exchange ${text(exchange) || '(default)'}${key ? ' (' + key + ')' : ''}` : ''
  return [resource, hosts].filter(Boolean).join(' @ ') || undefined
}

function shovelRow(row: Raw): ShovelRow {
  const state = text(row.state) || 'unknown'
  return {
    name: text(row.name), vhost: text(row.vhost), type: row.type === 'static' ? 'static' : 'dynamic',
    state, node: text(row.node) || undefined, timestamp: text(row.timestamp) || undefined,
    source: endpoint(row, 'src'), destination: endpoint(row, 'dest'),
    reason: state === 'terminated' || state === 'error' ? text(row.reason) || text(row.error) || undefined : undefined
  }
}

function federationRow(row: Raw): FederationRow {
  const type = row.type === 'queue' ? 'queue' : 'exchange'
  return {
    upstream: text(row.upstream), vhost: text(row.vhost), type, target: text(row[type]),
    status: text(row.status) || 'unknown', node: text(row.node) || undefined,
    uri: hostname(row.uri), error: text(row.error) || undefined, timestamp: text(row.timestamp) || undefined
  }
}

async function status<T>(request: Promise<Raw[]>, mapRow: (row: Raw) => T) {
  try {
    return { available: true, rows: (await request).map(mapRow) }
  } catch (error) {
    if (error instanceof ApiError) {
      if (error.status === 404) return { available: false, rows: [] }
      throw new ApiError(text(error.message), error.status)
    }
    throw error
  }
}

export function registerLinks(orca: OrcaWorkerApi, deps: { connection: () => Promise<BrokerConnection> }): void {
  orca.panels.handle('rmq.links', async input => {
    const asked = input?.vhost
    if (asked !== undefined && typeof asked !== 'string') {
      throw Object.assign(new Error('vhost must be a string.'), { code: 'invalid_params' as const })
    }
    const { config, password, provider } = await deps.connection()
    if (provider) requireCapability(provider, 'cluster', 'Shovels and federation')
    const vhost = asked || config.vhost || undefined
    const [shovels, federation] = await Promise.all([
      status(listShovelStatus(config, password, vhost), shovelRow),
      status(listFederationLinks(config, password, vhost), federationRow)
    ])
    return { shovels, federation }
  })
}
