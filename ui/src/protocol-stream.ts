import type { PeekMessage } from './actions'

/** Timestamp is Unix time in seconds, as used by AMQP timestamp fields. */
export type StreamOffset = 'first' | 'last' | 'next' | number | { timestamp: number }
export type StreamBrowseRequest = { vhost: string; queue: string; offset: StreamOffset; count?: number }
export type StreamMessage = PeekMessage & { offset: number | null }
export type StreamBrowseResult = { messages: StreamMessage[]; nextOffset: number | null }

declare module 'orca' {
  interface PluginRequests {
    /** Read-only stream browse; acknowledgements do not remove stream messages. */
    'rmq.streamBrowse': { input: StreamBrowseRequest; output: StreamBrowseResult }
  }
}
