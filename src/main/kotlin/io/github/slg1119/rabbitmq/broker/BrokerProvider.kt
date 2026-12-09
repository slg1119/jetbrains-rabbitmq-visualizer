package io.github.slg1119.rabbitmq.broker

import io.github.slg1119.rabbitmq.client.DeleteQueueOptions
import io.github.slg1119.rabbitmq.client.PublishInput
import io.github.slg1119.rabbitmq.client.PublishResult
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.RawData
import io.github.slg1119.rabbitmq.sqs.SqsPublishOptions
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject

// Port of ui/src/broker/provider.ts (Orca plugin).

const val RABBITMQ = "rabbitmq"
const val SQS = "sqs"

/** What the broker behind a profile supports; the panel hides what is false. */
@Serializable data class Capabilities(
    val topology: Boolean, val flow: Boolean, val cluster: Boolean, val connections: Boolean, val admin: Boolean,
    val tap: Boolean, val stream: Boolean, val exchanges: Boolean, val definitions: Boolean, val consumers: Boolean,
    val xDeath: Boolean, val moveTasks: Boolean, val fifo: Boolean, val cloudwatchRates: Boolean,
)

val RABBIT_CAPABILITIES = Capabilities(
    topology = true, flow = true, cluster = true, connections = true, admin = true,
    tap = true, stream = true, exchanges = true, definitions = true, consumers = true,
    xDeath = true, moveTasks = false, fifo = false, cloudwatchRates = false,
)

/** cloudwatchRates comes from the profile: `SQS_CAPABILITIES.copy(cloudwatchRates = ...)`. */
val SQS_CAPABILITIES = Capabilities(
    topology = false, flow = false, cluster = false, connections = false, admin = false,
    tap = false, stream = false, exchanges = false, definitions = false, consumers = false,
    xDeath = false, moveTasks = true, fifo = true, cloudwatchRates = false,
)

data class QueueOptions(val durable: Boolean = true, val autoDelete: Boolean = false, val arguments: JsonObject = JsonObject(emptyMap()))

/** Publish input plus the SQS extras; replay passes captured AMQP properties as rawProperties. */
data class BrokerPublishInput(val input: PublishInput, val sqs: SqsPublishOptions? = null, val rawProperties: JsonObject? = null)

interface BrokerProvider {
    /** RABBITMQ or SQS. */
    val kind: String
    val capabilities: Capabilities
    suspend fun fetchRaw(): RawData
    /** Same answer shape rmq.queue returns for RabbitMQ (queueDetail(row, bindings) plus sourceTypes); SQS adds `sqs`. */
    suspend fun queueDetail(vhost: String, name: String): JsonElement
    suspend fun publish(input: BrokerPublishInput): PublishResult
    /** Peeked messages in the Management API /get shape. SQS refuses a guarded requeue peek unless force. */
    suspend fun getMessages(vhost: String, queue: String, count: Int, requeue: Boolean, force: Boolean = false): JsonArray
    suspend fun purgeQueue(vhost: String, queue: String)
    suspend fun deleteQueue(vhost: String, queue: String, opts: DeleteQueueOptions)
    suspend fun declareQueue(vhost: String, name: String, opts: QueueOptions)
}

fun brokerName(kind: String) = if (kind == SQS) "SQS" else "RabbitMQ"

fun unsupported(kind: String, feature: String): RpcError = failure("invalid_params", "$feature is not available for ${brokerName(kind)} profiles.")

fun requireCapability(provider: BrokerProvider, enabled: (Capabilities) -> Boolean, feature: String) {
    if (!enabled(provider.capabilities)) throw unsupported(provider.kind, feature)
}

/** Port of `SqsProvider` in ui/src/sqs/provider.ts: the SQS-only operations handlers call. kind is always SQS. */
interface SqsBroker : BrokerProvider {
    suspend fun peekGuard(queue: String): io.github.slg1119.rabbitmq.sqs.PeekGuard
    /** suggested = first RedrivePolicy source, reason "dead-letter-routing-key", shovel false. */
    suspend fun redriveTargets(queue: String): io.github.slg1119.rabbitmq.domain.RedriveTargets
    /** Starts a move task: method "move-task", moved 0, taskHandle set. `to` null = back to source queues. */
    suspend fun redrive(from: String, to: String?, maxPerSecond: Int?): io.github.slg1119.rabbitmq.domain.RedriveResult
    suspend fun listMoveTasks(queue: String): List<io.github.slg1119.rabbitmq.sqs.MoveTask>
    suspend fun startMoveTask(input: io.github.slg1119.rabbitmq.sqs.MoveTaskStartRequest): String
    suspend fun cancelMoveTask(taskHandle: String): Long
    /** ms until PurgeQueue is allowed again for this queue (0 = now). Purges made through this provider only. */
    fun purgeCooldownMs(queue: String): Long
}
