// Request types for the watchlist (merged into the plugin's PluginRequests).
import type { WatchEntry } from './model'
declare module 'orca' {
  interface PluginRequests {
    /** Reads the watchlist, or replaces it when `entries` is given (plugin storage only; never the broker). */
    'rmq.watchlist': { input: { entries?: WatchEntry[] } | undefined; output: { entries: WatchEntry[] } }
  }
}
export {}
