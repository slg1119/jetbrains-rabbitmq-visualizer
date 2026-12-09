package io.github.slg1119.rabbitmq.sqs

import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.broker.BrokerPublishInput
import io.github.slg1119.rabbitmq.broker.QueueOptions
import io.github.slg1119.rabbitmq.broker.SQS
import io.github.slg1119.rabbitmq.broker.SQS_CAPABILITIES
import io.github.slg1119.rabbitmq.broker.SqsBroker
import io.github.slg1119.rabbitmq.client.DeleteQueueOptions
import io.github.slg1119.rabbitmq.client.PublishResult
import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.MessageStats
import io.github.slg1119.rabbitmq.domain.Rate
import io.github.slg1119.rabbitmq.domain.RawData
import io.github.slg1119.rabbitmq.domain.RawOverview
import io.github.slg1119.rabbitmq.domain.RawQueue
import io.github.slg1119.rabbitmq.domain.RedriveResult
import io.github.slg1119.rabbitmq.domain.RedriveTargets
import io.github.slg1119.rabbitmq.domain.queueDetail as consoleQueueDetail
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.serialization.json.*
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap

data class SqsConnectionConfig(
    val region: String,
    val endpoint: String? = null,
    val queuePrefix: String? = null,
    val cloudwatchRates: Boolean = false,
)

/** One ListQueues request per page and one GetQueueAttributes request per queue. */
fun estimateRequestsPerDay(queueCount: Int, pollSeconds: Int): Long {
    val listRequests = (queueCount + 999L) / 1000
    return (listRequests + queueCount) * 86_400 / pollSeconds
}

fun mapSqsError(action: String, e: Throwable): Throwable = when (e) {
    is CredentialException -> actionFailed(e.message ?: "$action failed.")
    is SqsError -> {
        val message = e.message ?: "$action failed."
        when (e.status) {
            400 -> if (e.awsCode in setOf("AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist")) {
                invalid("SQS queue not found.")
            } else {
                invalid(message)
            }
            403 -> failure("not_permitted", message)
            else -> actionFailed(message)
        }
    }
    else -> e
}

class SqsProvider(
    private val cfg: SqsConnectionConfig,
    private val client: SqsClient,
    private val now: () -> Long = System::currentTimeMillis,
) : SqsBroker {
    override val kind = SQS
    override val capabilities = SQS_CAPABILITIES.copy(cloudwatchRates = cfg.cloudwatchRates)

    private data class ListedQueue(val name: String, val row: RawQueue, val info: SqsQueueInfo, val targetArn: String?)
    private data class CloudWatchValues(val sent: Double? = null, val deleted: Double? = null, val age: Long? = null)

    private class CachedMetrics {
        val lock = Mutex()
        var expiresAt = Long.MIN_VALUE
        var values = CloudWatchValues()
    }

    private val metrics = ConcurrentHashMap<String, CachedMetrics>()
    private val purgeLock = Any()
    private val purgeUntil = mutableMapOf<String, Long>()
    private val purging = mutableSetOf<String>()

    @Volatile
    private var lastSources: Map<String, List<String>> = emptyMap()

    override suspend fun fetchRaw(): RawData =
        RawData(RawOverview(), mapQueues(listQueues(), ::addMetrics).map { it.row }, emptyList())

    override suspend fun queueDetail(vhost: String, name: String): JsonObject {
        val url = queueUrl(name)
        val queue = queueRecord(name, url, getAttributes(url))
        val detail = addMetrics(queue.withInfo(queue.info.copy(sourceQueues = lastSources[queue.info.arn])))
        val raw = buildJsonObject {
            RmqJson.encodeToJsonElement(detail.row).jsonObject.forEach { (key, value) -> put(key, value) }
            put("type", if (detail.info.fifo) "FIFO" else "Standard")
            put("durable", true)
        }
        return buildJsonObject {
            consoleQueueDetail(raw, emptyList()).forEach { (key, value) -> put(key, value) }
            putJsonObject("sourceTypes") {}
            put("sqs", RmqJson.encodeToJsonElement(detail.info))
        }
    }

    override suspend fun publish(input: BrokerPublishInput): PublishResult {
        val publish = input.input
        if (!publish.exchange.isNullOrEmpty()) throw invalid("SQS does not support exchanges.")
        val queue = publish.routingKey
        if (queue.isEmpty()) throw invalid("Give a routing key (the queue name).")
        val options = input.sqs
        if (queue.endsWith(".fifo") && options?.messageGroupId.isNullOrBlank()) {
            throw invalid("FIFO queues require a message group ID.")
        }
        val body = messageBody(publish.payload, publish.payloadEncoding)
        val url = queueUrl(queue)
        call("SendMessage", buildJsonObject {
            put("QueueUrl", url)
            put("MessageBody", body)
            publish.headers?.takeIf { it.isNotEmpty() }?.let { headers ->
                putJsonObject("MessageAttributes") {
                    for ((name, value) in headers) {
                        val primitive = value as? JsonPrimitive
                        putJsonObject(name) {
                            put("DataType", if (primitive?.numericValue() != null) "Number" else "String")
                            put("StringValue", primitive?.content ?: value.toString())
                        }
                    }
                }
            }
            options?.messageGroupId?.let { put("MessageGroupId", it) }
            options?.deduplicationId?.let { put("MessageDeduplicationId", it) }
            options?.delaySeconds?.let { put("DelaySeconds", it) }
        })
        return PublishResult(routed = true)
    }

    override suspend fun peekGuard(queue: String): PeekGuard =
        parseRedrivePolicy(getAttributes(queueUrl(queue), listOf("RedrivePolicy")).string("RedrivePolicy")).toGuard()

    override suspend fun getMessages(vhost: String, queue: String, count: Int, requeue: Boolean, force: Boolean): JsonArray {
        val url = queueUrl(queue)
        val attributes = getAttributes(url, listOf("RedrivePolicy", "VisibilityTimeout", "ApproximateNumberOfMessages"))
        val guard = parseRedrivePolicy(attributes.string("RedrivePolicy")).toGuard()
        if (requeue && guard.blocked && !force) {
            throw invalid("Peeking $queue counts as a receive: after ${guard.maxReceiveCount} receives SQS moves messages to ${guard.deadLetterQueue}. Confirm to peek anyway.")
        }

        val approx = attributes.long("ApproximateNumberOfMessages") ?: 0
        val visibility = if (requeue) 0 else attributes.long("VisibilityTimeout") ?: 30
        val messages = mutableListOf<JsonObject>()
        val seen = mutableSetOf<String>()
        while (messages.size < count) {
            val received = call("ReceiveMessage", buildJsonObject {
                put("QueueUrl", url)
                put("MaxNumberOfMessages", minOf(10, count - messages.size))
                put("VisibilityTimeout", visibility)
                put("MessageSystemAttributeNames", allAttributes)
                put("MessageAttributeNames", allAttributes)
            }).array("Messages").filterIsInstance<JsonObject>()
            val batch = if (requeue) received.filter { it.string("MessageId").orEmpty() !in seen } else received
            if (batch.isEmpty()) break
            if (!requeue) deleteMessages(url, batch)
            for (message in batch) {
                seen += message.string("MessageId").orEmpty()
                messages += peekMessage(message, queue, (approx - messages.size - 1).coerceAtLeast(0))
            }
        }
        return JsonArray(messages)
    }

    override fun purgeCooldownMs(queue: String): Long = synchronized(purgeLock) {
        val until = purgeUntil[queue] ?: return@synchronized 0
        val remaining = until - now()
        if (remaining <= 0) purgeUntil.remove(queue)
        remaining.coerceAtLeast(0)
    }

    override suspend fun purgeQueue(vhost: String, queue: String) {
        synchronized(purgeLock) {
            val remaining = if (queue in purging) PURGE_INTERVAL_MS else purgeCooldownMs(queue)
            if (remaining > 0) {
                val seconds = (remaining + 999) / 1000
                throw invalid("Purge is allowed once every 60 s; try again in $seconds s.")
            }
            purging += queue
        }
        try {
            val url = queueUrl(queue)
            call("PurgeQueue", buildJsonObject { put("QueueUrl", url) })
            synchronized(purgeLock) { purgeUntil[queue] = now() + PURGE_INTERVAL_MS }
        } finally {
            synchronized(purgeLock) { purging -= queue }
        }
    }

    override suspend fun deleteQueue(vhost: String, queue: String, opts: DeleteQueueOptions) {
        val url = queueUrl(queue)
        if (opts.ifEmpty) {
            val attributes = getAttributes(url, listOf("ApproximateNumberOfMessages"))
            if ((attributes.long("ApproximateNumberOfMessages") ?: 0) > 0) throw invalid("Queue $queue is not empty.")
        }
        call("DeleteQueue", buildJsonObject { put("QueueUrl", url) })
    }

    override suspend fun declareQueue(vhost: String, name: String, opts: QueueOptions) {
        val args = opts.arguments
        val attributes = buildJsonObject {
            for ((key, value) in args) {
                val attributeName = queueIntegerAttributes[key]
                if (attributeName != null) {
                    val number = (value as? JsonPrimitive)?.numericValue()?.wholeLong()?.takeIf { it >= 0 }
                        ?: throw invalid("$key must be a non-negative integer.")
                    put(attributeName, number.toString())
                } else if (key !in setOf("fifo", "deadLetterQueue", "maxReceiveCount")) {
                    throw invalid("Unsupported SQS queue argument: $key.")
                }
            }
            val fifo = name.endsWith(".fifo")
            if ("fifo" in args && args["fifo"] != JsonPrimitive(fifo)) {
                throw invalid("FIFO queue names must end in .fifo and Standard queue names must not.")
            }
            if (fifo) put("FifoQueue", "true")
            if ("deadLetterQueue" in args || "maxReceiveCount" in args) {
                val dlq = args.string("deadLetterQueue")
                val max = (args["maxReceiveCount"] as? JsonPrimitive)?.numericValue()?.wholeLong()
                if (dlq.isNullOrBlank() || max == null || max < 1) {
                    throw invalid("Give a dead-letter queue name and a positive integer maxReceiveCount.")
                }
                val arn = queueArn(dlq)
                put("RedrivePolicy", buildJsonObject {
                    put("deadLetterTargetArn", arn)
                    put("maxReceiveCount", max)
                }.toString())
            }
        }
        call("CreateQueue", buildJsonObject {
            put("QueueName", name)
            put("Attributes", attributes)
        })
    }

    override suspend fun redriveTargets(queue: String): RedriveTargets {
        val queues = listQueues()
        val suggested = queues.find { it.name == queue }?.info?.sourceQueues?.firstOrNull()
        return RedriveTargets(
            queues.map { it.name }.filter { it != queue }.sorted(),
            suggested,
            suggested?.let { "dead-letter-routing-key" },
            shovel = false,
        )
    }

    override suspend fun redrive(from: String, to: String?, maxPerSecond: Int?): RedriveResult =
        RedriveResult(method = "move-task", taskHandle = startMoveTask(MoveTaskStartRequest(from, to, maxPerSecond)))

    override suspend fun startMoveTask(input: MoveTaskStartRequest): String = coroutineScope {
        if (input.source == input.destination) throw invalid("Source and target are the same queue.")
        val source = async { queueArn(input.source) }
        val destination = input.destination?.takeIf { it.isNotEmpty() }?.let { async { queueArn(it) } }
        call("StartMessageMoveTask", buildJsonObject {
            put("SourceArn", source.await())
            destination?.await()?.let { put("DestinationArn", it) }
            input.maxPerSecond?.let { put("MaxNumberOfMessagesPerSecond", it) }
        }).string("TaskHandle")?.takeIf { it.isNotEmpty() }
            ?: throw actionFailed("SQS did not return a move task handle.")
    }

    override suspend fun listMoveTasks(queue: String): List<MoveTask> {
        val arn = queueArn(queue)
        return call("ListMessageMoveTasks", buildJsonObject {
            put("SourceArn", arn)
            put("MaxResults", 10)
        }).array("Results").filterIsInstance<JsonObject>().map { task ->
            MoveTask(
                taskHandle = task.string("TaskHandle"),
                status = task.string("Status").orEmpty(),
                sourceQueue = nameFromArn(task.string("SourceArn").orEmpty()),
                destinationQueue = task.string("DestinationArn")?.takeIf { it.isNotEmpty() }?.let(::nameFromArn),
                maxPerSecond = task.long("MaxNumberOfMessagesPerSecond")?.toInt(),
                moved = task.long("ApproximateNumberOfMessagesMoved") ?: 0,
                toMove = task.long("ApproximateNumberOfMessagesToMove"),
                startedAt = task.long("StartedTimestamp") ?: 0,
                failureReason = task.string("FailureReason"),
            )
        }.sortedByDescending { it.startedAt }
    }

    override suspend fun cancelMoveTask(taskHandle: String): Long =
        call("CancelMessageMoveTask", buildJsonObject { put("TaskHandle", taskHandle) })
            .long("ApproximateNumberOfMessagesMoved") ?: 0

    private suspend fun call(action: String, body: JsonObject): JsonObject = try {
        client.call(action, body)
    } catch (e: Exception) {
        throw mapSqsError(action, e)
    }

    private suspend fun queueUrl(name: String): String =
        call("GetQueueUrl", buildJsonObject { put("QueueName", name) }).string("QueueUrl")?.takeIf { it.isNotEmpty() }
            ?: throw actionFailed("SQS did not return a queue URL.")

    private suspend fun getAttributes(url: String, names: List<String> = listOf("All")): JsonObject =
        call("GetQueueAttributes", buildJsonObject {
            put("QueueUrl", url)
            put("AttributeNames", JsonArray(names.map(::JsonPrimitive)))
        }).obj("Attributes")

    private suspend fun queueArn(name: String): String =
        getAttributes(queueUrl(name), listOf("QueueArn")).string("QueueArn")?.takeIf { it.isNotEmpty() }
            ?: throw actionFailed("SQS did not return a queue ARN.")

    private suspend fun listQueues(): List<ListedQueue> {
        val urls = mutableListOf<String>()
        var token: String? = null
        do {
            val page = call("ListQueues", buildJsonObject {
                put("MaxResults", 1000)
                cfg.queuePrefix?.takeIf { it.isNotEmpty() }?.let { put("QueueNamePrefix", it) }
                token?.let { put("NextToken", it) }
            })
            urls += page.array("QueueUrls").mapNotNull { it.stringValue() }
            token = page.string("NextToken")?.takeIf { it.isNotEmpty() }
        } while (token != null)

        val queues = mapQueues(urls) { url -> queueRecord(url.substringAfterLast('/'), url, getAttributes(url)) }
        val sources = queues.filter { it.targetArn != null }.groupBy({ it.targetArn.orEmpty() }, { it.name })
        lastSources = sources
        return queues.map { queue -> queue.withInfo(queue.info.copy(sourceQueues = sources[queue.info.arn].orEmpty())) }
    }

    private fun queueRecord(name: String, url: String, attributes: JsonObject): ListedQueue {
        val policy = parseRedrivePolicy(attributes.string("RedrivePolicy"))
        val info = SqsQueueInfo(
            url = url,
            arn = attributes.string("QueueArn").orEmpty(),
            fifo = attributes.string("FifoQueue") == "true" || name.endsWith(".fifo"),
            visibilityTimeoutSeconds = attributes.long("VisibilityTimeout") ?: 30,
            retentionSeconds = attributes.long("MessageRetentionPeriod") ?: 345_600,
            delaySeconds = attributes.long("DelaySeconds") ?: 0,
            deadLetterQueue = policy?.let { nameFromArn(it.targetArn) },
            maxReceiveCount = policy?.maxReceiveCount,
        )
        val ready = attributes.long("ApproximateNumberOfMessages") ?: 0
        val unacked = attributes.long("ApproximateNumberOfMessagesNotVisible") ?: 0
        val row = RawQueue(
            name = name,
            vhost = cfg.region,
            messages = ready + unacked,
            messages_ready = ready,
            messages_unacknowledged = unacked,
            messages_delayed = attributes.long("ApproximateNumberOfMessagesDelayed") ?: 0,
            state = "running",
            sqs = info,
            arguments = info.deadLetterQueue?.let { dlq ->
                buildJsonObject {
                    put("x-dead-letter-exchange", "")
                    put("x-dead-letter-routing-key", dlq)
                }
            },
        )
        return ListedQueue(name, row, info, policy?.targetArn)
    }

    private fun ListedQueue.withInfo(info: SqsQueueInfo) = copy(row = row.copy(sqs = info), info = info)

    private suspend fun addMetrics(queue: ListedQueue): ListedQueue {
        if (!cfg.cloudwatchRates) return queue
        val key = queue.info.arn.ifEmpty { queue.info.url }
        val cache = metrics.computeIfAbsent(key) { CachedMetrics() }
        val values = cache.lock.withLock {
            val at = now()
            if (cache.expiresAt <= at) {
                cache.values = try {
                    loadMetrics(queue.name, at)
                } catch (error: CancellationException) {
                    throw error
                } catch (_: SqsError) {
                    CloudWatchValues()
                } catch (_: CredentialException) {
                    CloudWatchValues()
                }
                cache.expiresAt = at + METRIC_PERIOD_SECONDS * 1000L
            }
            cache.values
        }
        val info = queue.info.copy(oldestAgeSeconds = values.age)
        val stats = MessageStats(
            publish_details = values.sent?.let { Rate(it / METRIC_PERIOD_SECONDS) },
            deliver_get_details = values.deleted?.let { Rate(it / METRIC_PERIOD_SECONDS) },
        )
        return queue.copy(info = info, row = queue.row.copy(sqs = info, message_stats = stats))
    }

    private suspend fun loadMetrics(queue: String, at: Long): CloudWatchValues {
        val end = Math.floorDiv(at, METRIC_PERIOD_SECONDS * 1000L) * METRIC_PERIOD_SECONDS
        val results = client.cloudwatch("GetMetricData", buildJsonObject {
            put("StartTime", end - METRIC_PERIOD_SECONDS)
            put("EndTime", end)
            putJsonArray("MetricDataQueries") {
                for ((id, name, stat) in metricQueries) {
                    addJsonObject {
                        put("Id", id)
                        putJsonObject("MetricStat") {
                            putJsonObject("Metric") {
                                put("Namespace", "AWS/SQS")
                                put("MetricName", name)
                                putJsonArray("Dimensions") {
                                    addJsonObject {
                                        put("Name", "QueueName")
                                        put("Value", queue)
                                    }
                                }
                            }
                            put("Period", METRIC_PERIOD_SECONDS)
                            put("Stat", stat)
                        }
                    }
                }
            }
        }).array("MetricDataResults").filterIsInstance<JsonObject>()
        fun value(id: String) = (results.find { it.string("Id") == id }?.array("Values")?.firstOrNull() as? JsonPrimitive)
            ?.numericValue()
        return CloudWatchValues(value("sent")?.toDouble(), value("deleted")?.toDouble(), value("age")?.toLong())
    }

    private suspend fun deleteMessages(url: String, batch: List<JsonObject>) {
        val failed = call("DeleteMessageBatch", buildJsonObject {
            put("QueueUrl", url)
            putJsonArray("Entries") {
                batch.forEachIndexed { index, message ->
                    addJsonObject {
                        put("Id", index.toString())
                        message.string("ReceiptHandle")?.let { put("ReceiptHandle", it) }
                    }
                }
            }
        }).array("Failed").size
        if (failed > 0) throw actionFailed("SQS failed to delete $failed of ${batch.size} messages in a batch.")
    }
}

private const val METRIC_PERIOD_SECONDS = 300
private const val PURGE_INTERVAL_MS = 60_000L
private val allAttributes = JsonArray(listOf(JsonPrimitive("All")))
private val queueIntegerAttributes = mapOf(
    "visibilityTimeout" to "VisibilityTimeout",
    "retentionSeconds" to "MessageRetentionPeriod",
    "delaySeconds" to "DelaySeconds",
)
private val metricQueries = listOf(
    Triple("sent", "NumberOfMessagesSent", "Sum"),
    Triple("deleted", "NumberOfMessagesDeleted", "Sum"),
    Triple("age", "ApproximateAgeOfOldestMessage", "Maximum"),
)

private data class RedrivePolicy(val targetArn: String, val maxReceiveCount: Int)

private fun parseRedrivePolicy(value: String?): RedrivePolicy? {
    if (value.isNullOrEmpty()) return null
    val policy = try {
        RmqJson.parseToJsonElement(value) as? JsonObject
    } catch (_: IllegalArgumentException) {
        null
    }
    val arn = policy?.string("deadLetterTargetArn")?.takeIf { it.isNotEmpty() }
    val count = policy?.long("maxReceiveCount")
    if (arn == null || count == null || count !in 1..Int.MAX_VALUE.toLong()) {
        throw actionFailed("SQS returned an invalid RedrivePolicy.")
    }
    return RedrivePolicy(arn, count.toInt())
}

private fun RedrivePolicy?.toGuard() = if (this == null) PeekGuard(blocked = false)
    else PeekGuard(true, maxReceiveCount, nameFromArn(targetArn))

private suspend fun <T, R> mapQueues(values: List<T>, transform: suspend (T) -> R): List<R> = coroutineScope {
    val permits = Semaphore(8)
    values.map { value -> async { permits.withPermit { transform(value) } } }.awaitAll()
}

private fun messageBody(payload: String, encoding: String?): String {
    if (encoding != "base64") return payload
    try {
        val bytes = Base64.getDecoder().decode(payload.filterNot { it in " \t\n\u000C\r" })
        return Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString()
    } catch (_: IllegalArgumentException) {
        throw invalid("The base64 payload must encode valid UTF-8.")
    } catch (_: CharacterCodingException) {
        throw invalid("The base64 payload must encode valid UTF-8.")
    }
}

private fun peekMessage(message: JsonObject, queue: String, remaining: Long): JsonObject {
    val attributes = message.obj("Attributes")
    val payload = message.string("Body").orEmpty()
    val info = SqsMessageInfo(
        messageId = message.string("MessageId").orEmpty(),
        receiveCount = (attributes.long("ApproximateReceiveCount") ?: 1).toInt(),
        sentAt = attributes["SentTimestamp"]?.let { attributes.long("SentTimestamp") ?: 0 },
        firstReceivedAt = attributes["ApproximateFirstReceiveTimestamp"]?.let { attributes.long("ApproximateFirstReceiveTimestamp") ?: 0 },
        deadLetterSourceArn = attributes.string("DeadLetterQueueSourceArn"),
        messageGroupId = attributes.string("MessageGroupId"),
    )
    return buildJsonObject {
        put("payload", payload)
        put("payload_encoding", "string")
        put("payload_bytes", payload.toByteArray(Charsets.UTF_8).size)
        put("redelivered", info.receiveCount > 1)
        put("exchange", "")
        put("routing_key", queue)
        put("message_count", remaining)
        putJsonObject("properties") {
            put("message_id", info.messageId)
            putJsonObject("headers") {
                for ((name, raw) in message.obj("MessageAttributes")) {
                    val value = raw as? JsonObject ?: continue
                    val text = value.string("StringValue")
                    if (value.string("DataType")?.substringBefore('.') == "Number") {
                        val number = text?.toNumber()
                        put(name, number?.let { JsonPrimitive(it.wholeLong() ?: it) } ?: JsonNull)
                    } else {
                        (text ?: value.string("BinaryValue"))?.let { put(name, it) }
                    }
                }
            }
            put("sqs", RmqJson.encodeToJsonElement(info))
        }
    }
}

private fun invalid(message: String) = failure("invalid_params", message)
private fun actionFailed(message: String) = failure("action_failed", message)
private fun nameFromArn(arn: String) = arn.substringAfterLast(':')
private fun JsonElement?.stringValue() = (this as? JsonPrimitive)?.takeIf { it.isString }?.content
private fun JsonObject.string(key: String) = this[key].stringValue()
private fun JsonObject.obj(key: String) = this[key] as? JsonObject ?: JsonObject(emptyMap())
private fun JsonObject.array(key: String) = this[key] as? JsonArray ?: JsonArray(emptyList())
private fun JsonObject.long(key: String) = (this[key] as? JsonPrimitive)?.content?.toNumber()?.wholeLong()
private fun JsonPrimitive.numericValue() = takeUnless { it.isString }?.content?.toNumber()
private fun String.toNumber() = trim().ifEmpty { "0" }.toBigDecimalOrNull()?.takeIf { it.toDouble().isFinite() }
private fun java.math.BigDecimal.wholeLong(): Long? = try {
    longValueExact()
} catch (_: ArithmeticException) {
    null
}
