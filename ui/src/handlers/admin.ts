// Admin section reads and panel-only policy writes.
import type { OrcaWorkerApi } from 'orca/worker'
import { ADMIN_SECTIONS, POLICY_TAGS, policyProblem, policyTargetProblem, type AdminCell, type AdminResult, type AdminSection } from '../protocol-admin'
import {
  ApiError, listAdminVhosts, listUsers, listPermissions, listPolicies, putPolicy, deletePolicy, listFeatureFlags, getOverviewInfo, listNodeInfo
} from '../client'
import type { Config } from '../model'
import { requireCapability } from '../broker/provider'
import type { HandlerDeps } from './index'

type Raw = Record<string, unknown>
type Row = Record<string, AdminCell>
const obj = (v: unknown): Raw => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Raw) : {})
const str = (v: unknown) => (typeof v === 'string' ? v : '')
const num = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) ? v : 0)
const words = (v: unknown) => (Array.isArray(v) ? v.filter(x => typeof x === 'string').join(', ') : str(v))

/** Milliseconds as "3d 4h 12m". */
export function formatUptime(ms: number): string {
  if (!(ms > 0)) return '—'
  const m = Math.floor(ms / 60_000), d = Math.floor(m / 1440), h = Math.floor((m % 1440) / 60)
  return [d ? `${d}d` : '', d || h ? `${h}h` : '', `${m % 60}m`].filter(Boolean).join(' ')
}

// Each row is built from named fields only, so nothing else (a password_hash) can pass through.
export const vhostAdminRow = (r: Raw): Row => ({
  name: str(r.name), messages: num(r.messages), ready: num(r.messages_ready), unacked: num(r.messages_unacknowledged),
  tracing: r.tracing === true, defaultQueueType: str(r.default_queue_type) || str(obj(r.metadata).default_queue_type) || 'classic'
})
export const userRow = (r: Raw): Row => ({ name: str(r.name), tags: words(r.tags) || '(none)' })
export const permissionRow = (r: Raw): Row => ({
  user: str(r.user), vhost: str(r.vhost), configure: str(r.configure), write: str(r.write), read: str(r.read)
})
export const policyRow = (r: Raw): Row => ({
  name: str(r.name), vhost: str(r.vhost), pattern: str(r.pattern), applyTo: str(r['apply-to']) || 'all',
  // Editing replaces the entire definition, so send complete JSON even for long policies.
  priority: num(r.priority), definition: JSON.stringify(r.definition ?? {})
})
export const featureFlagRow = (r: Raw): Row => ({ name: str(r.name), state: str(r.state), stability: str(r.stability), description: str(r.desc) })

const text = (row: Row, key: string) => String(row[key] ?? '')
const by = (...keys: string[]) => (a: Row, b: Row) => {
  for (const key of keys) {
    const order = text(a, key).localeCompare(text(b, key))
    if (order) return order
  }
  return 0
}

async function readSection(section: AdminSection, c: Config, p: string): Promise<Omit<AdminResult, 'section'>> {
  switch (section) {
    case 'vhosts': return { rows: (await listAdminVhosts(c, p)).map(vhostAdminRow).sort(by('name')) }
    case 'users': return { rows: (await listUsers(c, p)).map(userRow).sort(by('name')) }
    case 'permissions': return { rows: (await listPermissions(c, p)).map(permissionRow).sort(by('user', 'vhost')) }
    case 'policies': return { rows: (await listPolicies(c, p)).map(policyRow).sort(by('vhost', 'name')) }
    case 'featureFlags': return { rows: (await listFeatureFlags(c, p)).map(featureFlagRow).sort(by('name')) }
    case 'node': {
      const [overview, nodes] = await Promise.all([getOverviewInfo(c, p), listNodeInfo(c, p)])
      const o = obj(overview)
      const node = nodes.map(obj).find(n => str(n.name) === str(o.node)) ?? obj(nodes[0])
      const versions = new Map(
        (Array.isArray(node.applications) ? node.applications : []).map(obj).map(a => [str(a.name), str(a.version)] as const)
      )
      const plugins = (Array.isArray(node.enabled_plugins) ? node.enabled_plugins : []).filter((x): x is string => typeof x === 'string')
      const info = [
        { label: 'Cluster', value: str(o.cluster_name) },
        { label: 'Node', value: str(node.name) || str(o.node) },
        { label: 'RabbitMQ', value: str(node.rabbitmq_version) || str(o.rabbitmq_version) },
        { label: 'Erlang', value: str(node.erlang_version) || str(o.erlang_version) },
        { label: 'Management', value: str(o.management_version) },
        { label: 'Uptime', value: formatUptime(num(node.uptime)) },
        { label: 'Running', value: node.running === false ? 'no' : node.running === true ? 'yes' : '' },
        { label: 'Nodes in cluster', value: nodes.length ? String(nodes.length) : '' }
      ].filter(x => x.value)
      return { info, rows: plugins.sort().map(name => ({ name, version: versions.get(name) || '' })) }
    }
  }
}

export function registerAdmin(orca: OrcaWorkerApi, deps: HandlerDeps): void {
  orca.panels.handle('rmq.admin', async input => {
    const section = input?.section
    if (!(ADMIN_SECTIONS as readonly unknown[]).includes(section)) {
      throw Object.assign(new Error(`section must be one of ${ADMIN_SECTIONS.join(', ')}.`), { code: 'invalid_params' as const })
    }
    const { config, password, provider } = await deps.connection()
    if (provider) requireCapability(provider, 'admin', 'Admin')
    try {
      return { section, ...(await readSection(section, config, password)) }
    } catch (error) {
      // RabbitMQ answers 401 when the user lacks the administrator (or policymaker) tag, and a
      // proxy may answer 403: a normal state for this tab, shown as a Callout, not a failure.
      if (error instanceof ApiError && (error.status === 401 || error.status === 403)) {
        return { section, rows: [], denied: error.message }
      }
      throw error
    }
  })

  function writePolicy(action: string, problem: string | undefined, write: (c: Config, p: string) => Promise<void>) {
    if (problem) throw Object.assign(new Error(problem), { code: 'invalid_params' as const })
    return deps.mutate(action, async (config, password, provider) => {
      requireCapability(provider, 'admin', 'Policies')
      try {
        await write(config, password)
        return {}
      } catch (error) {
        if (error instanceof ApiError && (error.status === 401 || error.status === 403)) {
          throw Object.assign(new Error(`${action} needs a RabbitMQ user with the ${POLICY_TAGS} tag.`), { code: 'not_permitted' as const })
        }
        throw error
      }
    })
  }
  orca.panels.handle('rmq.putPolicy', input =>
    writePolicy('Save policy', policyProblem(input), (c, p) => putPolicy(c, p, input)))
  orca.panels.handle('rmq.deletePolicy', input =>
    writePolicy('Delete policy', policyTargetProblem(input), (c, p) => deletePolicy(c, p, input)))
}
