// Panel ↔ worker requests for the live tap (copies messages through a temporary orca.tap.* queue).
// Merges into src/protocol.ts's PluginRequests. Errors: not_permitted (readOnly), unsupported
// (default-exchange only / headers without a pattern), limit (too many taps), not_found.
export type TapTarget = { vhost: string; exchange?: string; queue?: string; routingKey?: string }
export type TapStartResult = { tapId: string; queue: string; bindings: number }
export type TapMessage = {
  seq: number
  ts: number
  exchange: string
  routingKey: string
  redelivered: boolean
  properties: Record<string, unknown>
  payload: string
  payloadEncoding: 'string' | 'base64'
  bytes: number
  truncated: boolean
}
export type TapPollResult = { messages: TapMessage[]; dropped: number; active: boolean }
/** `queue` is the tap's own orca.tap.* queue; a queue target's name is in `targetQueue`. */
export type TapInfo = TapTarget & { tapId: string; queue: string; startedAt: number; targetQueue?: string }

declare module 'orca' {
  interface PluginRequests {
    'rmq.tap.start': { input: TapTarget; output: TapStartResult }
    'rmq.tap.poll': { input: { tapId: string; max?: number }; output: TapPollResult }
    'rmq.tap.stop': { input: { tapId: string }; output: { ok: true } }
    'rmq.tap.list': { output: { taps: TapInfo[] } }
  }
}
