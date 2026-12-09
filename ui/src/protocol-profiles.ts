// Panel ↔ worker requests for broker profiles (merged into the plugin's PluginRequests).
// Credentials go in, never out: answers carry only presence flags.
import type { Profile, ProfileTone } from './profiles'
import type { SnapshotProfile } from './model'
import type { SqsProfileFields } from './protocol-sqs'

export type ProfileView = Profile & { hasPassword: boolean; hasAwsSecret?: boolean }

export type ProfilesState = {
  /** Saved profiles, in order. */
  profiles: ProfileView[]
  /** Stored active id ('default' when none). */
  activeId: string
  pinned: boolean
  /** The profile in use now (a detected workspace profile included) and any detection. */
  current: SnapshotProfile
}

type SqsProfileInput = {
  kind: 'sqs'
  sqs: SqsProfileFields
  /** Empty or omitted values keep the stored credentials. */
  secretAccessKey?: string
  sessionToken?: string
}

export type SaveProfileInput = {
  /** Omit to create; give an existing id to edit. */
  id?: string
  name: string
  readOnly?: boolean
  tone?: ProfileTone | null
  /** Activate it after saving. */
  activate?: boolean
} & (SqsProfileInput | {
  kind?: 'rabbitmq'
  url: string
  amqpPort?: number
  username: string
  vhost: string
  /** A new password; omit (or undefined) to keep the stored one, '' to clear it. */
  password?: string
})

export type TestProfileInput =
  /** A saved profile, the Default one, or a detected workspace profile by id. */
  | { id: string; kind?: undefined }
  /** Unsaved form values; `password` omitted uses the stored one of `id` when given. */
  | { id?: string; kind?: 'rabbitmq'; url: string; username: string; vhost?: string; password?: string }
  /** Unsaved SQS form values; omitted credentials use the stored ones of `id` when given. */
  | ({ id?: string; name?: string } & SqsProfileInput)

export type SqsTestResult = { ok: true; queues: number } | { ok: false; error: string }
export type TestProfileResult = { ok: true; cluster: string | null; version: string | null; url: string } | { ok: false; error: string; url?: string } | { ok: true; queues: number }

declare module 'orca' {
  interface PluginRequests {
    'rmq.profiles.list': { output: ProfilesState }
    /** Creates or edits a saved profile (credentials go into Orca secrets). */
    'rmq.profiles.save': { input: SaveProfileInput; output: ProfilesState & { id: string } }
    /** Saves the detected workspace profile, its in-memory password included, as a regular profile. */
    'rmq.profiles.saveDetected': { input: { name?: string } | undefined; output: ProfilesState & { id: string } }
    /** Deletes a saved profile and its credentials; when it was active, Default becomes active. */
    'rmq.profiles.delete': { input: { id: string }; output: ProfilesState }
    /** Makes a profile active and polls at once. `pinned` sets the pin (choosing a saved or Default profile while a workspace profile is detected pins it). */
    'rmq.profiles.activate': { input: { id: string; pinned?: boolean }; output: ProfilesState }
    /** Tests the saved profile or the current form against its broker. */
    'rmq.testProfile': { input: TestProfileInput; output: TestProfileResult }
  }
}
