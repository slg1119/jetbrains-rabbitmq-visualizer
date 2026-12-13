// Read-only status. Only hostnames cross the bridge, never connection URIs.
export type LinksRequest = { vhost?: string }

export type ShovelRow = {
  name: string
  vhost: string
  type: 'static' | 'dynamic'
  state: string
  node?: string
  source?: string
  destination?: string
  reason?: string
  timestamp?: string
}

export type FederationRow = {
  upstream: string
  vhost: string
  type: 'exchange' | 'queue'
  target: string
  status: string
  node?: string
  uri?: string
  error?: string
  timestamp?: string
}

export type LinksResult = {
  shovels: { available: boolean; rows: ShovelRow[] }
  federation: { available: boolean; rows: FederationRow[] }
}

// Broker diagnostics and request failures can echo URIs or credential fields.
export function linkText(value: unknown): string {
  if (typeof value !== 'string') return ''
  return value.replace(/\b(?:amqps?|https?):\/\/\S+/gi, '[redacted]')
    .replace(/\b(?:password|passwd|secret|token|authorization)["']?\s*[:=].*/gi, '[redacted]')
}

declare module 'orca' {
  interface PluginRequests {
    'rmq.links': { input: LinksRequest; output: LinksResult }
  }
}
