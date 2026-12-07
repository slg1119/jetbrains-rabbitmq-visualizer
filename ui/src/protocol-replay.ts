import type { RedriveCount, RedriveResult, ReplayMessage } from './message-tools'
import type { PublishResult } from './actions'

export type MoveMessagesRequest = { vhost: string; source: string; destination: string; destinationVhost?: string; count?: RedriveCount }
export type ReplayRequest = { vhost: string; exchange: string; routingKey?: string; messages: ReplayMessage[]; ratePerSecond?: number }
export type ReplayProgress = { sent: number; total: number }

declare module 'orca' {
  interface PluginRequests {
    'rmq.moveMessages': { input: MoveMessagesRequest; output: RedriveResult }
    'rmq.replay': { input: ReplayRequest; output: PublishResult }
  }
  interface PluginPanelEvents {
    'rmq.replay.progress': ReplayProgress
  }
}
