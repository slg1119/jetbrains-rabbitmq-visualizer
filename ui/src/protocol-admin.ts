// Panel ↔ worker requests for the Topology and Admin tabs (read only); merges into src/protocol.ts's PluginRequests.
import type { Topology } from './topology-model'

export const ADMIN_SECTIONS = ['vhosts', 'users', 'permissions', 'policies', 'featureFlags', 'node'] as const
export type AdminSection = (typeof ADMIN_SECTIONS)[number]
export type AdminCell = string | number | boolean | null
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
  }
}
