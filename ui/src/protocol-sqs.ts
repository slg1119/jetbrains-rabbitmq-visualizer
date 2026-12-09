// SQS contract shared by the worker (src/sqs/*, src/worker.ts), the panel (src/ui/*) and the MCP tools.
// Types only. Requests merge into src/protocol.ts's PluginRequests. See
// docs/superpowers/specs/2026-12-09-sqs-support-design.md.

/** Per-queue SQS settings carried on RawQueue/QueueRow (`sqs`). */
export type SqsQueueInfo = {
  url: string
  arn: string
  fifo: boolean
  visibilityTimeoutSeconds: number
  retentionSeconds: number
  delaySeconds: number
  /** From RedrivePolicy: this queue dead-letters into `deadLetterQueue` after `maxReceiveCount` receives. */
  deadLetterQueue?: string
  maxReceiveCount?: number
  /** Queues whose RedrivePolicy points at this one. */
  sourceQueues?: string[]
  /** CloudWatch ApproximateAgeOfOldestMessage, when cloudwatchRates is on. */
  oldestAgeSeconds?: number
}

/** SendMessage extras. FIFO queues need messageGroupId; deduplicationId is optional with content-based dedup. */
export type SqsPublishOptions = { messageGroupId?: string; deduplicationId?: string; delaySeconds?: number }

/** Message details SQS returns, put in PeekMessage.properties.sqs by the provider. */
export type SqsMessageInfo = {
  messageId: string
  receiveCount: number
  sentAt?: number
  firstReceivedAt?: number
  deadLetterSourceArn?: string
  messageGroupId?: string
}

export type PeekGuardRequest = { vhost: string; queue: string }
/** blocked: a requeue peek would raise ApproximateReceiveCount on a queue with a RedrivePolicy. */
export type PeekGuard = { blocked: boolean; maxReceiveCount?: number; deadLetterQueue?: string }

export type MoveTaskStatus = 'RUNNING' | 'COMPLETED' | 'CANCELLING' | 'CANCELLED' | 'FAILED'
export type MoveTask = {
  taskHandle?: string
  status: MoveTaskStatus
  sourceQueue: string
  /** Absent: back to each message's original source queue. */
  destinationQueue?: string
  maxPerSecond?: number
  moved: number
  toMove?: number
  startedAt: number
  failureReason?: string
}
export type MoveTasksRequest = { queue: string }
export type MoveTaskStartRequest = { source: string; destination?: string; maxPerSecond?: number }
export type MoveTaskCancelRequest = { taskHandle: string }

/** The worker asks the panel for an MFA code (event `rmq.mfaRequired`); the panel answers with rmq.mfaCode. */
export type MfaRequired = { requestId: string; profile: string; serial: string }
export type MfaCodeRequest = { requestId: string; code: string | null }

/** SQS profile fields on Profile (src/profiles.ts) when kind is 'sqs'. */
export type SqsProfileFields = {
  region: string
  auth: 'keys' | 'profile'
  /** Access key id when auth is 'keys' (not secret; the secret key and session token live in secrets). */
  accessKeyId?: string
  /** Name in ~/.aws when auth is 'profile'. */
  awsProfile?: string
  /** LocalStack or ElasticMQ, e.g. http://localhost:9324. */
  endpoint?: string
  queuePrefix?: string
  cloudwatchRates?: boolean
}

declare module 'orca' {
  interface PluginRequests {
    /** SQS: whether peeking this queue could move messages to its DLQ. Read only. */
    'rmq.peekGuard': { input: PeekGuardRequest; output: PeekGuard }
    /** SQS: message move tasks whose source is this queue (newest first). Read only. */
    'rmq.moveTasks': { input: MoveTasksRequest; output: { tasks: MoveTask[] } }
    /** SQS: starts a message move task from a DLQ. Refused with not_permitted when readOnly. */
    'rmq.moveTask.start': { input: MoveTaskStartRequest; output: { taskHandle: string } }
    /** SQS: cancels a running move task. Refused with not_permitted when readOnly. */
    'rmq.moveTask.cancel': { input: MoveTaskCancelRequest; output: { moved: number } }
    /** Answer to the rmq.mfaRequired event; null cancels. */
    'rmq.mfaCode': { input: MfaCodeRequest; output: { ok: true } }
  }
}
export {}
