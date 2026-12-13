// Panel ↔ worker requests for the Topology and Admin tabs.
import type { Topology } from './topology-model'

export const ADMIN_SECTIONS = ['vhosts', 'users', 'permissions', 'policies', 'featureFlags', 'node'] as const
export type AdminSection = (typeof ADMIN_SECTIONS)[number]
export type AdminCell = string | number | boolean | null
export type PolicyTarget = { vhost: string; name: string }
export type PutPolicyRequest = PolicyTarget & {
  pattern: string
  applyTo: 'queues' | 'exchanges' | 'all'
  priority: number
  definition: Record<string, string | number | boolean | string[]>
}
export const POLICY_TAGS = 'policymaker or administrator'

export function isPolicyValue(value: unknown): value is PutPolicyRequest['definition'][string] {
  return typeof value === 'string' || typeof value === 'boolean' || Number.isFinite(value) ||
    (Array.isArray(value) && value.every(v => typeof v === 'string'))
}

export function policyTargetProblem(input: PolicyTarget): string | undefined {
  if (typeof input?.vhost !== 'string' || !input.vhost.trim()) return 'Virtual host must be a non-empty string.'
  if (typeof input.name !== 'string' || !input.name.trim()) return 'Name must be a non-empty string.'
  // URL clients normalize these segments before sending the request.
  if ([input.vhost, input.name].some(s => s === '.' || s === '..')) return 'Virtual host and name cannot be . or ..'
}

export function policyProblem(input: PutPolicyRequest): string | undefined {
  const target = policyTargetProblem(input)
  if (target) return target
  if (typeof input.pattern !== 'string' || !input.pattern.trim()) return 'Pattern must be a non-empty string.'
  try { new RegExp(input.pattern) } catch { return 'Pattern must be a valid regular expression.' }
  if (!['queues', 'exchanges', 'all'].includes(input.applyTo)) return 'Apply to must be queues, exchanges or all.'
  if (!Number.isInteger(input.priority)) return 'Priority must be an integer.'
  const d = input.definition
  if (!d || typeof d !== 'object' || Array.isArray(d) || !Object.keys(d).length) return 'Definition must be a non-empty object.'
  for (const [key, value] of Object.entries(d)) {
    if (!key.trim()) return 'Definition keys must be non-empty.'
    if (!isPolicyValue(value)) return `Unsupported value for "${key}" in Definition.`
  }
}

export type AdminResult = {
  section: AdminSection
  /** Table rows by column key (see src/ui/admin.tsx). Users never carry password hashes. */
  rows: Record<string, AdminCell>[]
  /** Node info: label/value pairs shown above the plugin table. */
  info?: { label: string; value: string }[]
  /** Set when RabbitMQ answered 401/403: the user lacks the administrator (or policymaker) tag. */
  denied?: string
}

declare module 'orca' {
  interface PluginRequests {
    /** Exchanges, bindings and queues (with dead-letter arguments) of one vhost, or all when vhost is omitted. */
    'rmq.topology': { input: { vhost?: string }; output: Topology }
    'rmq.mcpStatus': { output: { running: boolean; address: string | null; clients: number; allowWrites: boolean } }
    /** One Admin tab section. A 401/403 answers `denied` instead of failing. */
    'rmq.admin': { input: { section: AdminSection }; output: AdminResult }
    'rmq.putPolicy': { input: PutPolicyRequest; output: Record<string, never> }
    'rmq.deletePolicy': { input: PolicyTarget; output: Record<string, never> }
  }
}
