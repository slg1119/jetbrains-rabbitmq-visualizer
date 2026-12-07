// Panel ↔ worker requests for broker profiles (merged into the plugin's PluginRequests).
// Passwords go in, never out: answers carry only `hasPassword`.
import type { Profile, ProfileTone } from './profiles'
import type { SnapshotProfile } from './model'

export type ProfileView = Profile & { hasPassword: boolean }

export type ProfilesState = {
  /** Saved profiles, in order. */
  profiles: ProfileView[]
  /** Stored active id ('default' when none). */
  activeId: string
  pinned: boolean
  /** The profile in use now (a detected workspace profile included) and any detection. */
  current: SnapshotProfile
}

export type SaveProfileInput = {
  /** Omit to create; give an existing id to edit. */
  id?: string
  name: string
  url: string
  amqpPort?: number
  username: string
  vhost: string
  readOnly: boolean
  tone?: ProfileTone | null
  /** A new password; omit (or undefined) to keep the stored one, '' to clear it. */
  password?: string
  /** Activate it after saving. */
  activate?: boolean
}

export type TestProfileInput =
  /** A saved profile, the Default one, or a detected workspace profile by id. */
  | { id: string }
  /** Unsaved form values; `password` omitted uses the stored one of `id` when given. */
  | { id?: string; url: string; username: string; vhost?: string; password?: string }

export type TestProfileResult = { ok: true; cluster: string | null; version: string | null; url: string } | { ok: false; error: string; url: string }

declare module 'orca' {
  interface PluginRequests {
    'rmq.profiles.list': { output: ProfilesState }
    /** Creates or edits a saved profile (password → secrets `password:<id>`). */
    'rmq.profiles.save': { input: SaveProfileInput; output: ProfilesState & { id: string } }
    /** Saves the detected workspace profile, its in-memory password included, as a regular profile. */
    'rmq.profiles.saveDetected': { input: { name?: string } | undefined; output: ProfilesState & { id: string } }
    /** Deletes a saved profile and its password; when it was active, Default becomes active. */
    'rmq.profiles.delete': { input: { id: string }; output: ProfilesState }
    /** Makes a profile active and polls at once. `pinned` sets the pin (choosing a saved or Default profile while a workspace profile is detected pins it). */
    'rmq.profiles.activate': { input: { id: string; pinned?: boolean }; output: ProfilesState }
    /** GET /api/overview with a profile's (or form's) URL and credentials. */
    'rmq.testProfile': { input: TestProfileInput; output: TestProfileResult }
  }
}
