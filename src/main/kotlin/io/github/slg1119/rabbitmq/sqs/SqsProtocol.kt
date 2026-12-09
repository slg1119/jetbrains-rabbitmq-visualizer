package io.github.slg1119.rabbitmq.sqs

import kotlinx.serialization.Serializable

// Port of ui/src/protocol-sqs.ts (Orca plugin): the shared SQS contract. Field names match the panel JSON.

/** Per-queue SQS settings carried on RawQueue/QueueRow (`sqs`). */
@Serializable data class SqsQueueInfo(
    val url: String,
    val arn: String,
    val fifo: Boolean,
    val visibilityTimeoutSeconds: Long,
    val retentionSeconds: Long,
    val delaySeconds: Long,
    /** From RedrivePolicy: this queue dead-letters into `deadLetterQueue` after `maxReceiveCount` receives. */
    val deadLetterQueue: String? = null,
    val maxReceiveCount: Int? = null,
    /** Queues whose RedrivePolicy points at this one. */
    val sourceQueues: List<String>? = null,
    /** CloudWatch ApproximateAgeOfOldestMessage, when cloudwatchRates is on. */
    val oldestAgeSeconds: Long? = null,
)

/** SendMessage extras. FIFO queues need messageGroupId; deduplicationId is optional with content-based dedup. */
@Serializable data class SqsPublishOptions(val messageGroupId: String? = null, val deduplicationId: String? = null, val delaySeconds: Int? = null)

/** Message details SQS returns, put in the peeked message's properties.sqs. */
@Serializable data class SqsMessageInfo(
    val messageId: String,
    val receiveCount: Int,
    val sentAt: Long? = null,
    val firstReceivedAt: Long? = null,
    val deadLetterSourceArn: String? = null,
    val messageGroupId: String? = null,
)

@Serializable data class PeekGuardRequest(val vhost: String = "", val queue: String)
/** blocked: a requeue peek would raise ApproximateReceiveCount on a queue with a RedrivePolicy. */
@Serializable data class PeekGuard(val blocked: Boolean, val maxReceiveCount: Int? = null, val deadLetterQueue: String? = null)

/** status: RUNNING, COMPLETED, CANCELLING, CANCELLED or FAILED. */
@Serializable data class MoveTask(
    val taskHandle: String? = null,
    val status: String,
    val sourceQueue: String,
    /** Absent: back to each message's original source queue. */
    val destinationQueue: String? = null,
    val maxPerSecond: Int? = null,
    val moved: Long,
    val toMove: Long? = null,
    val startedAt: Long,
    val failureReason: String? = null,
)
@Serializable data class MoveTasksRequest(val queue: String)
@Serializable data class MoveTaskStartRequest(val source: String, val destination: String? = null, val maxPerSecond: Int? = null)
@Serializable data class MoveTaskCancelRequest(val taskHandle: String)

/** The backend asks the panel for an MFA code (event `rmq.mfaRequired`); the panel answers with rmq.mfaCode. */
@Serializable data class MfaRequired(val requestId: String, val profile: String, val serial: String)
@Serializable data class MfaCodeRequest(val requestId: String, val code: String? = null)

/** SQS profile fields on Profile when kind is "sqs". auth: "keys" or "profile". */
@Serializable data class SqsProfileFields(
    val region: String,
    val auth: String,
    /** Access key id when auth is "keys" (not secret; the secret key and session token live in PasswordSafe). */
    val accessKeyId: String? = null,
    /** Name in ~/.aws when auth is "profile". */
    val awsProfile: String? = null,
    /** LocalStack or ElasticMQ, e.g. http://localhost:9324. */
    val endpoint: String? = null,
    val queuePrefix: String? = null,
    val cloudwatchRates: Boolean? = null,
)
