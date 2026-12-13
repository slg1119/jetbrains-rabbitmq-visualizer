// Message tools: the publish/peek/purge/deleteQueue/declareQueue/closeConnection handlers of
// ui/src/worker.ts, plus ui/src/handlers/index.ts (redrive, redrive targets, search fetch, peekAnswer)
// and ui/src/handlers/redrive.ts (DLQ redrive by dynamic shovel or get + republish).
package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.Connection
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.sqs.MoveTask
import io.github.slg1119.rabbitmq.sqs.MoveTaskStartRequest
import io.github.slg1119.rabbitmq.sqs.PeekGuard
import io.github.slg1119.rabbitmq.sqs.SqsPublishOptions
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.text.Collator
import java.util.Locale

object MessageHandlers : HandlerGroup {
    private val ok = buildJsonObject { put("ok", true) }

    override fun register(service: RabbitService) {
        val registry = service.registry
        registry.handle("rmq.publish") { raw -> publishMessages(service, raw.asInput()) }
        registry.handle("rmq.peek") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val count = clamp(input["count"], 1, MAX_PEEK, 1)
            val requeue = input["requeue"] != JsonPrimitive(false)
            val force = input["force"] == JsonPrimitive(true)
            service.mutate(if (requeue) "Get messages" else "Get messages (ack, remove)") { c ->
                // Payloads are trimmed to keep the answer under the 1 MiB cap (see peekAnswer).
                peekAnswer(c.provider.getMessages(vhost, queue, count, requeue, force), requeue)
            }
        }
        registry.handle("rmq.peekGuard") { raw ->
            val input = raw.asInput()
            text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            readSqs(service, "Peek guard", "Peek guard") { provider ->
                RmqJson.encodeToJsonElement(PeekGuard.serializer(), provider.peekGuard(queue))
            }
        }
        registry.handle("rmq.moveTasks") { raw ->
            val queue = text(raw.asInput()["queue"], "queue")
            readSqs(service, "List message move tasks", "Message move tasks") { provider ->
                val tasks = provider.listMoveTasks(queue)
                buildJsonObject { put("tasks", JsonArray(tasks.map { RmqJson.encodeToJsonElement(MoveTask.serializer(), it) })) }
            }
        }
        registry.handle("rmq.moveTask.start") { raw ->
            val input = raw.asInput()
            val source = text(input["source"], "source")
            val destination = input["destination"]?.let { text(it, "destination", true) }?.ifEmpty { null }
            service.mutate("Start message move task") { c ->
                val provider = c.provider.requireSqs("Message move tasks")
                val taskHandle = provider.startMoveTask(MoveTaskStartRequest(source, destination, moveTaskRate(input["maxPerSecond"])))
                buildJsonObject { put("taskHandle", taskHandle) }
            }
        }
        registry.handle("rmq.moveTask.cancel") { raw ->
            val taskHandle = text(raw.asInput()["taskHandle"], "taskHandle")
            service.mutate("Cancel message move task") { c ->
                val moved = c.provider.requireSqs("Message move tasks").cancelMoveTask(taskHandle)
                buildJsonObject { put("moved", moved) }
            }
        }
        registry.handle("rmq.purge") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            service.mutate("Purge of \"$queue\"") { c ->
                val provider = c.provider
                provider.purgeQueue(vhost, queue)
                if (provider is SqsBroker) JsonObject(ok + ("cooldownMs" to JsonPrimitive(provider.purgeCooldownMs(queue)))) else ok
            }
        }
        registry.handle("rmq.deleteQueue") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val opts = DeleteQueueOptions(ifEmpty = input["ifEmpty"] == JsonPrimitive(true), ifUnused = input["ifUnused"] == JsonPrimitive(true))
            service.mutate("Delete of \"$queue\"") { c -> c.provider.deleteQueue(vhost, queue, opts); ok }
        }
        registry.handle("rmq.declareQueue") { raw -> declareQueue(service, raw.asInput()); ok }
        registry.handle("rmq.declareExchange") { raw -> declareExchange(service, raw.asInput()); ok }
        registry.handle("rmq.deleteExchange") { raw ->
            val input = raw.asInput()
            val vhost = nonEmptyText(input["vhost"], "vhost")
            val name = exchangeName(input["name"])
            service.mutate("Delete exchange") { c ->
                requireCapability(c.provider, { it.exchanges }, "Exchanges")
                service.client.deleteExchange(c.config, c.password, vhost, name, input["ifUnused"] == JsonPrimitive(true))
                ok
            }
        }
        registry.handle("rmq.bind") { raw ->
            val input = raw.asInput()
            val vhost = nonEmptyText(input["vhost"], "vhost")
            val source = bindingSource(input["source"])
            val destination = nonEmptyText(input["destination"], "destination")
            val type = bindingDestination(input["destinationType"])
            val routingKey = text(input["routingKey"], "routingKey", true)
            if (input["arguments"] == JsonNull) throw failure("invalid_params", "arguments must be an object.")
            val args = record(input["arguments"], "arguments", ::isHeaderValue) ?: JsonObject(emptyMap())
            service.mutate("Bind") { c ->
                requireCapability(c.provider, { it.topology }, "Topology")
                service.client.bind(c.config, c.password, vhost, source, destination, type, routingKey, args)
                ok
            }
        }
        registry.handle("rmq.unbind") { raw ->
            val input = raw.asInput()
            val vhost = nonEmptyText(input["vhost"], "vhost")
            val source = bindingSource(input["source"])
            val destination = nonEmptyText(input["destination"], "destination")
            val type = bindingDestination(input["destinationType"])
            val propertiesKey = nonEmptyText(input["propertiesKey"], "propertiesKey")
            service.mutate("Unbind") { c ->
                requireCapability(c.provider, { it.topology }, "Topology")
                service.client.unbind(c.config, c.password, vhost, source, destination, type, propertiesKey)
                ok
            }
        }
        registry.handle("rmq.closeConnection") { raw ->
            val name = text(raw.asInput()["name"], "name")
            service.mutate("Close connection") { c ->
                requireCapability(c.provider, { it.connections }, "Connections")
                service.client.closeConnection(c.config, c.password, name)
                ok
            }
        }
        registry.handle("rmq.redriveTargets") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            redriveTargets(service, vhost, queue)
        }
        registry.handle("rmq.redrive") { raw -> redrive(service, raw.asInput()) }
        registry.handle("rmq.moveMessages") { raw -> moveMessages(service, raw.asInput()) }
        registry.handle("rmq.replay") { raw -> replay(service, raw.asInput()) }
        registry.handle("rmq.searchFetch") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val count = clamp(input["count"], 1, MAX_SEARCH_FETCH, 1)
            // Requeue only: these messages go back to the queue (marked redelivered).
            service.mutate("Fetch for search") { c ->
                val provider = c.provider
                val messages = if (provider is SqsBroker) provider.getMessages(vhost, queue, count, requeue = true) else {
                    val truncate = maxOf(512, SEARCH_PAYLOAD_BUDGET / count)
                    service.client.getMessages(c.config, c.password, vhost, queue, count, true, GetMessagesOptions(max = MAX_SEARCH_FETCH, truncate = truncate))
                }
                peekAnswer(messages, true)
            }
        }
    }
}

internal suspend fun declareQueue(service: RabbitService, input: JsonObject, existing: Connection? = null) {
    val vhost = text(input["vhost"], "vhost", true)
    val name = text(input["name"], "name")
    val args = record(input["arguments"], "arguments", ::isHeaderValue)
    service.mutate("Declare of \"$name\"", existing) { c ->
        c.provider.declareQueue(vhost, name, QueueOptions(
            durable = input["durable"] != JsonPrimitive(false),
            autoDelete = input["autoDelete"] == JsonPrimitive(true),
            arguments = args ?: JsonObject(emptyMap()),
        ))
    }
}

internal suspend fun declareExchange(service: RabbitService, input: JsonObject, existing: Connection? = null) {
    val vhost = nonEmptyText(input["vhost"], "vhost")
    val name = exchangeName(input["name"])
    val type = text(input["type"], "type")
    if (type !in setOf("direct", "fanout", "topic", "headers"))
        throw failure("invalid_params", "Unknown exchange type.")
    service.mutate("Declare exchange", existing) { c ->
        requireCapability(c.provider, { it.exchanges }, "Exchanges")
        service.client.declareExchange(c.config, c.password, vhost, name, type,
            durable = input["durable"] != JsonPrimitive(false),
            autoDelete = input["autoDelete"] == JsonPrimitive(true),
            internal = input["internal"] == JsonPrimitive(true))
    }
}

private fun JsonElement?.asInput(): JsonObject = this as? JsonObject ?: JsonObject(emptyMap())

private fun BrokerProvider.requireSqs(feature: String): SqsBroker =
    this as? SqsBroker ?: throw unsupported(kind, feature)

private suspend fun readSqs(service: RabbitService, action: String, feature: String, block: suspend (SqsBroker) -> JsonElement): JsonElement =
    try { block(service.connection().provider.requireSqs(feature)) }
    catch (e: CancellationException) { throw e }
    catch (e: Exception) { throw mapError(action, e) }

private fun moveTaskRate(value: JsonElement?): Int? {
    if (value == null) return null
    return (value as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
        ?.takeIf { it in 1.0..500.0 && it % 1 == 0.0 }?.toInt()
        ?: throw failure("invalid_params", "maxPerSecond must be a whole number 1–500.")
}

private fun sqsPublishOptions(value: JsonElement?): SqsPublishOptions? {
    if (value == null || value == JsonNull) return null
    val options = value as? JsonObject ?: throw failure("invalid_params", "sqs must be an object.")
    fun string(key: String) = options[key]?.takeUnless { it == JsonNull }?.let { text(it, "sqs.$key", true) }
    val delay = options["delaySeconds"]?.takeUnless { it == JsonNull }?.let {
        (it as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
            ?.takeIf { n -> n in Int.MIN_VALUE.toDouble()..Int.MAX_VALUE.toDouble() && n % 1 == 0.0 }?.toInt()
            ?: throw failure("invalid_params", "sqs.delaySeconds must be a whole number.")
    }
    return SqsPublishOptions(string("messageGroupId"), string("deduplicationId"), delay)
}

// Spaces are legal in broker identifiers and binding properties keys; only the empty string is forbidden.
private fun nonEmptyText(value: JsonElement?, field: String): String {
    val str = text(value, field, true)
    if (str.isEmpty()) throw failure("invalid_params", "$field must be a non-empty string.")
    return str
}

private fun exchangeName(value: JsonElement?): String {
    val name = nonEmptyText(value, "name")
    if (utf8Bytes(name) > 255 || name.startsWith("amq."))
        throw failure("invalid_params", "Exchange name must be at most 255 UTF-8 bytes and not start with amq.")
    return name
}

private fun bindingSource(value: JsonElement?): String {
    val source = nonEmptyText(value, "source")
    if (source == "amq.default") throw failure("invalid_params", "Cannot bind the default exchange.")
    return source
}

private fun bindingDestination(value: JsonElement?): BindingDestination = when (text(value, "destinationType")) {
    "queue" -> BindingDestination.QUEUE
    "exchange" -> BindingDestination.EXCHANGE
    else -> throw failure("invalid_params", "destinationType must be queue or exchange.")
}

private fun isHeaderValue(v: JsonElement) = v is JsonPrimitive && v != JsonNull
private fun isPropertyValue(v: JsonElement) = v is JsonPrimitive && v != JsonNull && (v.isString || v.booleanOrNull == null)

/**
 * The rmq.publish handler (also for the MCP server): validates [input] (TS `PublishRequest`), then
 * publishes `repeat` copies one after another. Answers `{ sent, routed, unrouted }`. A failure after
 * the first copy says how many were sent: "Sent N of M messages, then: …".
 */
suspend fun publishMessages(service: RabbitService, input: JsonObject, existing: Connection? = null): JsonObject {
    val vhost = text(input["vhost"], "vhost", true)
    val exchange = text(input["exchange"].orEmptyString(), "exchange", true)
    val routingKey = text(input["routingKey"].orEmptyString(), "routingKey", true)
    val payload = text(input["payload"].orEmptyString(), "payload", true)
    if (exchange.isEmpty() && routingKey.isEmpty()) throw failure("invalid_params", "Give a routing key (the queue name) for the default exchange.")
    if (utf8Bytes(payload) > MAX_PAYLOAD_BYTES) throw failure("invalid_params", "Payload is over ${MAX_PAYLOAD_BYTES / 1024} KiB.")
    val rawEncoding = input["payloadEncoding"]
    val payloadEncoding = if (rawEncoding == null || rawEncoding == JsonNull) "string" else (rawEncoding as? JsonPrimitive)?.takeIf { it.isString }?.content
    if (payloadEncoding != "string" && payloadEncoding != "base64") throw failure("invalid_params", "payloadEncoding must be string or base64.")
    val headers = record(input["headers"], "headers", ::isHeaderValue)
    val properties = record(input["properties"], "properties", ::isPropertyValue)
    for (key in properties?.keys.orEmpty()) {
        if (key !in PROPERTY_KEYS || key == "content_type") throw failure("invalid_params", "Unknown property \"$key\"; use contentType for content_type.")
    }
    val repeat = clamp(input["repeat"], 1, MAX_REPEAT, 1)
    val contentType = if (!input.containsKey("contentType")) null else text(input["contentType"], "contentType", true)
    val persistent = input["persistent"] != JsonPrimitive(false)
    val request = PublishInput(vhost, exchange, routingKey, payload, payloadEncoding, contentType, headers, persistent, properties)
    return service.mutate(if (repeat == 1) "Publish" else "Publish $repeat messages", existing) { c ->
        val brokerInput = BrokerPublishInput(request, sqs = if (c.provider is SqsBroker) sqsPublishOptions(input["sqs"]) else null)
        var sent = 0
        var routed = 0
        for (i in 0 until repeat) {
            try {
                val answer = c.provider.publish(brokerInput)
                sent++
                if (answer.routed) routed++
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (sent == 0) throw e
                val mapped = mapError("Publish", e)
                throw failure(mapped.code, "Sent $sent of $repeat messages, then: ${mapped.message}")
            }
        }
        RmqJson.encodeToJsonElement(PublishSummaryResult.serializer(), PublishSummaryResult(sent, routed, sent - routed)).jsonObject
    }
}

/** TS `input?.field ?? ''`: absent or null is the empty string. */
private fun JsonElement?.orEmptyString(): JsonElement = if (this == null || this == JsonNull) JsonPrimitive("") else this

/**
 * The answer to rmq.peek and rmq.searchFetch: messages with payloads trimmed to keep the whole answer
 * under the 1 MiB cap (see fitMessages). The server counts down as it hands messages out;
 * requeued ones go back, so they count again.
 */
fun peekAnswer(messages: JsonArray, requeue: Boolean): JsonObject {
    val fitted = fitMessages(messages.map { toPeek(it as? JsonObject ?: JsonObject(emptyMap())) })
    val last = fitted.lastOrNull()
    val result = PeekResult(fitted, if (last == null) 0 else last.remaining + if (requeue) fitted.size else 0)
    return RmqJson.encodeToJsonElement(PeekResult.serializer(), result).jsonObject
}

fun toPeek(m: PeekedMessage): PeekMessage {
    fun string(key: String) = (m[key] as? JsonPrimitive)?.takeIf { it.isString }?.content
    fun number(key: String) = (m[key] as? JsonPrimitive)?.takeIf { !it.isString && it != JsonNull }?.let { it.longOrNull ?: it.doubleOrNull?.toLong() }
    return PeekMessage(
        payload = string("payload") ?: "",
        encoding = if (string("payload_encoding") == "base64") "base64" else "string",
        bytes = number("payload_bytes") ?: 0,
        redelivered = m["redelivered"] == JsonPrimitive(true),
        exchange = string("exchange") ?: "",
        routingKey = string("routing_key") ?: "",
        properties = m["properties"] as? JsonObject ?: JsonObject(emptyMap()),
        remaining = number("message_count") ?: 0,
    )
}

// ---------------------------------------------------------------------------
// DLQ redrive (ui/src/handlers/redrive.ts)

/** Tests shorten the shovel poll. */
data class RedriveTiming(val pollMs: Long = 500, val maxWaitMs: Long = 100_000)

private data class RedriveJob(val vhost: String, val from: String, val to: String, val count: RedriveCount, val stripXDeath: Boolean, val destinationVhost: String? = null) {
    val dest get() = destinationVhost ?: vhost
}

/**
 * The rmq.redrive handler (also for the MCP server): validates [request] (TS `RedriveRequest`:
 * vhost, from, to, count = "all" or 1–10000, stripXDeath) and runs one redrive under the readOnly
 * guard. Answers a `RedriveResult`.
 */
suspend fun redrive(
    service: RabbitService, request: JsonObject, timing: RedriveTiming = RedriveTiming(), existing: Connection? = null,
): JsonObject {
    val vhost = text(request["vhost"], "vhost", true)
    val from = text(request["from"], "from")
    val connection = existing ?: service.connection()
    val provider = connection.provider
    if (provider is SqsBroker) {
        val to = text(request["to"].orEmptyString(), "to", true).ifEmpty { null }
        if (from == to) throw failure("invalid_params", "Source and target are the same queue.")
        val rate = moveTaskRate(request["maxPerSecond"])
        val action = if (to == null) "Redrive from \"$from\"" else "Redrive from \"$from\" to \"$to\""
        val result = service.mutate(action, connection) { provider.redrive(from, to, rate) }
        return RmqJson.encodeToJsonElement(RedriveResult.serializer(), result).jsonObject
    }
    val to = text(request["to"], "to")
    val rawCount = request["count"] as? JsonPrimitive
    val count: RedriveCount? = when {
        rawCount == JsonPrimitive("all") -> RedriveCount.All
        rawCount != null && !rawCount.isString && rawCount != JsonNull && rawCount.booleanOrNull == null -> parseRedriveCount(jsString(rawCount))
        else -> null
    }
    if (count == null) throw failure("invalid_params", "count must be \"all\" or a whole number 1–10000.")
    if (from == to) throw failure("invalid_params", "Source and target are the same queue.")
    val stripXDeath = request["stripXDeath"] != JsonPrimitive(false)
    val result = service.mutate("Redrive from \"$from\" to \"$to\"", connection) { c ->
        runRedrive(service.client, c.config, c.password, RedriveJob(vhost, from, to, count, stripXDeath), timing)
    }
    return RmqJson.encodeToJsonElement(RedriveResult.serializer(), result).jsonObject
}

/**
 * The rmq.moveMessages handler (ui/src/handlers/move.ts): a user-chosen move from one queue to
 * another (optionally in another vhost), through the same guarded transfer as redrive, x-death kept.
 */
suspend fun moveMessages(service: RabbitService, request: JsonObject, timing: RedriveTiming = RedriveTiming()): JsonObject {
    val vhost = request["vhost"]
    val source = request["source"]
    val destination = request["destination"]
    val destinationVhost = request["destinationVhost"]
    fun isText(v: JsonElement?) = v is JsonPrimitive && v.isString
    if (!isText(vhost) || !isText(source) || (source as JsonPrimitive).content.isBlank() || !isText(destination) || (destination as JsonPrimitive).content.isBlank() ||
        (destinationVhost != null && destinationVhost != JsonNull && !isText(destinationVhost)))
        throw failure("invalid_params", "vhost, source and destination queues are required.")
    val rawCount = request["count"] as? JsonPrimitive
    val count: RedriveCount? = when {
        rawCount == null || rawCount == JsonNull -> RedriveCount.Count(1)
        rawCount == JsonPrimitive("all") -> RedriveCount.All
        !rawCount.isString && rawCount.booleanOrNull == null -> parseRedriveCount(jsString(rawCount))
        else -> null
    }
    if (count == null) throw failure("invalid_params", "count must be \"all\" or a whole number 1–10000.")
    val v = (vhost as JsonPrimitive).content
    val dv = (destinationVhost as? JsonPrimitive)?.takeIf { it.isString }?.content
    if (source.content == destination.content && (dv ?: v) == v) throw failure("invalid_params", "Source and target are the same queue.")
    val result = service.mutate("Move messages") { c ->
        if (c.provider is SqsBroker) throw unsupported(SQS, "Moving messages")
        runRedrive(service.client, c.config, c.password, RedriveJob(v, source.content, destination.content, count, false, dv), timing)
    }
    return RmqJson.encodeToJsonElement(RedriveResult.serializer(), result).jsonObject
}

const val MAX_REPLAY_MESSAGES = 1000
const val DEFAULT_REPLAY_RATE = 50
const val MAX_REPLAY_RATE = 500

private class ReplayItem(val payload: String, val encoding: String, val routingKey: String, val properties: JsonObject)
private val plainReplayFileName = Regex("[!-~]{1,124}")

private fun replayOptions(options: SqsPublishOptions?, item: ReplayItem, fileId: String, sent: Int): SqsPublishOptions? {
    val archivedGroup = (item.properties["sqs"] as? JsonObject)?.str("messageGroupId")
    val group = options?.messageGroupId ?: archivedGroup
    val deduplicationId = options?.deduplicationId ?: if (item.routingKey.endsWith(".fifo")) "$fileId-$sent" else null
    if (options == null && group == null && deduplicationId == null) return null
    return SqsPublishOptions(group, deduplicationId, options?.delaySeconds)
}

/**
 * The rmq.replay handler (ui/src/handlers/replay.ts): publishes exported messages one after another
 * at ratePerSecond, keeping each message's encoding and properties. Posts rmq.replay.progress every
 * 50 messages. A failure after the first message says how many were sent.
 */
suspend fun replay(service: RabbitService, input: JsonObject, sleep: suspend (Long) -> Unit = { delay(it) }): JsonObject {
    fun isText(v: JsonElement?) = v is JsonPrimitive && v.isString
    val routingKeyEl = input["routingKey"]
    if (!isText(input["vhost"]) || !isText(input["exchange"]) || (routingKeyEl != null && routingKeyEl != JsonNull && !isText(routingKeyEl)))
        throw failure("invalid_params", "Invalid replay destination.")
    val vhost = (input["vhost"] as JsonPrimitive).content
    val exchange = (input["exchange"] as JsonPrimitive).content
    val defaultKey = (routingKeyEl as? JsonPrimitive)?.takeIf { it.isString }?.content
    val list = input["messages"] as? JsonArray
    if (list == null || list.size < 1 || list.size > MAX_REPLAY_MESSAGES) throw failure("invalid_params", "Replay must contain 1–$MAX_REPLAY_MESSAGES messages.")
    val rateEl = input["ratePerSecond"] as? JsonPrimitive
    val rate = if (rateEl == null || rateEl == JsonNull) DEFAULT_REPLAY_RATE else rateEl.takeIf { !it.isString }?.doubleOrNull?.takeIf { it % 1.0 == 0.0 }?.toInt() ?: -1
    if (rate < 1 || rate > MAX_REPLAY_RATE) throw failure("invalid_params", "ratePerSecond must be a whole number 1–$MAX_REPLAY_RATE.")
    val items = list.mapIndexed { i, el ->
        val m = el as? JsonObject
        val payload = (m?.get("payload") as? JsonPrimitive)?.takeIf { it.isString }?.content
        val enc = (m?.get("payloadEncoding") as? JsonPrimitive)?.takeIf { it.isString }?.content
        val key = m?.get("routingKey")
        val props = m?.get("properties")
        val headers = m?.get("headers")
        if (m == null || payload == null || utf8Bytes(payload) > MAX_PAYLOAD_BYTES || (enc != "string" && enc != "base64") ||
            (key != null && key != JsonNull && !isText(key)) || (props != null && props !is JsonObject) || (headers != null && headers !is JsonObject))
            throw failure("invalid_params", "Invalid replay message ${i + 1}.")
        val routingKey = (key as? JsonPrimitive)?.takeIf { it.isString }?.content ?: defaultKey ?: ""
        if ((exchange.isEmpty() || exchange == "amq.default") && routingKey.isEmpty())
            throw failure("invalid_params", "Message ${i + 1} needs a routing key for the default exchange.")
        val properties = JsonObject((props as? JsonObject ?: JsonObject(emptyMap())) + (if (headers is JsonObject) mapOf("headers" to headers) else emptyMap()))
        ReplayItem(payload, enc, routingKey, properties)
    }
    return service.mutate("Replay messages") { c ->
        val provider = c.provider
        val sqs = provider.kind == SQS
        val options = if (sqs) sqsPublishOptions(input["sqs"]) else null
        val fileId = if (sqs) {
            val fileName = input["fileName"]?.let { text(it, "fileName", true) }.orEmpty().ifEmpty { "messages.json" }
            if (plainReplayFileName.matches(fileName)) fileName
            else MessageDigest.getInstance("SHA-256").digest(fileName.toByteArray(StandardCharsets.UTF_8)).toHexString()
        } else ""
        var sent = 0
        var routed = 0
        var lastStart = 0L
        for (item in items) {
            try {
                if (sent > 0) sleep(maxOf(0L, Math.ceil(1000.0 / rate - (System.currentTimeMillis() - lastStart)).toLong()))
                if (!currentCoroutineContext().isActive) throw CancellationException("the request was cancelled")
                lastStart = System.currentTimeMillis()
                val headers = (item.properties["headers"] as? JsonObject)?.let { JsonObject(it.filterValues(::isHeaderValue)) }
                val request = PublishInput(vhost, exchange, item.routingKey, item.payload, item.encoding, headers = headers)
                val extras = if (sqs) replayOptions(options, item, fileId, sent) else null
                val answer = provider.publish(BrokerPublishInput(request, sqs = extras, rawProperties = item.properties))
                sent++
                if (answer.routed) routed++
                if (sent % 50 == 0) {
                    try { service.host.emit("rmq.replay.progress", buildJsonObject { put("sent", sent); put("total", items.size) }) } catch (_: Exception) {}
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (sent == 0) throw e
                val detail = "Sent $sent of ${items.size}, then: ${message(e)}"
                if (e is ApiError) throw ApiError(detail, e.status)
                if (e is RpcError) throw failure(e.code, detail)
                throw failure("action_failed", detail)
            }
        }
        buildJsonObject { put("sent", sent); put("routed", routed); put("unrouted", sent - routed) }
    }
}

/** `String(n)` for a JSON number: 3 and 3.0 are "3", 1.5 is "1.5". */
private fun jsString(n: JsonPrimitive): String {
    val d = n.doubleOrNull ?: return n.content
    return if (d.isFinite() && d == kotlin.math.floor(d) && kotlin.math.abs(d) < 1e21) java.math.BigDecimal(d).toBigInteger().toString() else n.content
}

/** The vhost's other queues and the detected redrive target of a DLQ (read only, no readOnly guard). */
suspend fun redriveTargets(service: RabbitService, vhost: String, queue: String, existing: Connection? = null): JsonObject {
    val c = existing ?: service.connection()
    val provider = c.provider
    val targets = try {
        if (provider is SqsBroker) provider.redriveTargets(queue)
        else redriveTargets(service.client, c.config, c.password, vhost, queue)
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        throw mapError("Redrive targets", e)
    }
    val answer = RmqJson.encodeToJsonElement(RedriveTargets.serializer(), targets).jsonObject
    // SQS reports an absent source as explicit null for both fields.
    return if (provider is SqsBroker) JsonObject(mapOf("suggested" to JsonNull, "reason" to JsonNull) + answer) else answer
}

private suspend fun redriveTargets(client: ManagementClient, c: Config, p: String, vhost: String, queue: String): RedriveTargets = coroutineScope {
    val queues = async { client.listVhostQueues(c, p, vhost) }
    val shovel = async {
        try { client.shovelsEnabled(c, p) } catch (e: CancellationException) { throw e } catch (e: Exception) { false }
    }
    val infos = queues.await().mapNotNull { q ->
        val o = q as? JsonObject ?: return@mapNotNull null
        val name = o.str("name") ?: ""
        if (name.isEmpty()) null else DlqQueueInfo(name, o.str("vhost") ?: vhost, o["arguments"])
    }
    val found = detectDlqSource(infos, vhost, queue)
    val collator = Collator.getInstance(Locale.ROOT)
    RedriveTargets(
        queues = infos.map { it.name }.filter { it != queue }.sortedWith(collator::compare),
        suggested = found?.name,
        reason = found?.reason,
        shovel = shovel.await(),
    )
}

private fun JsonObject.str(key: String) = (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content
private fun num(v: JsonElement?): Long = (v as? JsonPrimitive)?.takeIf { !it.isString }?.doubleOrNull?.takeIf { it.isFinite() }?.toLong() ?: 0
private fun message(e: Throwable) = e.message ?: e.toString()

/** Runs one redrive. Throws only before any message moved (bad target, unreachable broker). */
private suspend fun runRedrive(client: ManagementClient, c: Config, p: String, job: RedriveJob, timing: RedriveTiming): RedriveResult {
    if (job.from == job.to && job.dest == job.vhost) throw failure("invalid_params", "Source and target are the same queue.")
    // Both queues must exist: an unroutable publish would drop the message.
    client.getQueue(c, p, job.dest, job.to)
    val source = client.getQueue(c, p, job.vhost, job.from) as? JsonObject
    if (!job.stripXDeath && client.shovelsEnabled(c, p)) return shovel(client, c, p, job, num(source?.get("messages_ready")), timing)
    return republish(client, c, p, job)
}

private suspend fun republish(client: ManagementClient, c: Config, p: String, job: RedriveJob): RedriveResult {
    val limit = when (val count = job.count) {
        RedriveCount.All -> MAX_REDRIVE
        is RedriveCount.Count -> minOf(MAX_REDRIVE, count.n)
    }
    val result = RedriveResult(method = "republish")
    while (result.moved < limit) {
        if (!currentCoroutineContext().isActive) {
            result.error = "the request was cancelled; stopped between batches"
            break
        }
        val want = minOf(REDRIVE_BATCH, limit - result.moved)
        // Whole payloads (no truncate): the copy we republish must be the message itself.
        val batch = try {
            client.getMessages(c, p, job.vhost, job.from, want, false, GetMessagesOptions(truncate = null)).map { it as? JsonObject ?: JsonObject(emptyMap()) }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (result.moved == 0) throw e
            result.error = message(e)
            break
        }
        if (batch.isEmpty()) break
        for (i in batch.indices) {
            val m = batch[i]
            var problem: String? = null
            try {
                val answer = client.publishRaw(c, p, job.dest, "", job.to, outgoing(m, job.stripXDeath), payloadOf(m), encodingOf(m))
                if (!answer.routed) problem = "RabbitMQ did not route a message to \"${job.to}\""
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                problem = message(e)
            }
            if (problem == null) {
                result.moved++
                continue
            }
            // Never lose a message: everything fetched but not moved goes back to the source queue.
            val rest = batch.subList(i, batch.size)
            result.failed += rest.size
            result.returned += sendBack(client, c, p, job, rest)
            result.error = problem
            return result
        }
        if (batch.size < want) break
    }
    return result
}

/** Puts messages back on the source queue as they were (x-death kept). Answers how many made it. */
private suspend fun sendBack(client: ManagementClient, c: Config, p: String, job: RedriveJob, messages: List<JsonObject>): Int {
    var returned = 0
    for (m in messages) {
        try {
            val answer = withContext(NonCancellable) { client.publishRaw(c, p, job.vhost, "", job.from, props(m), payloadOf(m), encodingOf(m)) }
            if (answer.routed) returned++
        } catch (e: Exception) {
            // counted as not returned; the result says so
        }
    }
    return returned
}

private fun props(m: JsonObject): JsonObject = m["properties"] as? JsonObject ?: JsonObject(emptyMap())
private fun outgoing(m: JsonObject, strip: Boolean): JsonObject = if (strip) stripDeathHeaders(props(m)) else props(m)
private fun payloadOf(m: JsonObject): String = (m["payload"] as? JsonPrimitive)?.takeIf { it.isString }?.content ?: ""
private fun encodingOf(m: JsonObject): String = if (m.str("payload_encoding") == "base64") "base64" else "string"

private fun encodeUriComponent(s: String): String =
    URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20").replace("%21", "!").replace("%27", "'")
        .replace("%28", "(").replace("%29", ")").replace("%7E", "~")

private suspend fun shovel(client: ManagementClient, c: Config, p: String, job: RedriveJob, ready: Long, timing: RedriveTiming): RedriveResult {
    val result = RedriveResult(method = "shovel")
    // A shovel with src-delete-after N waits for N messages, so never ask for more than are there.
    val count = when (val n = job.count) {
        RedriveCount.All -> ready
        is RedriveCount.Count -> minOf(n.n.toLong(), ready)
    }
    if (count <= 0) return result
    val name = "orca-redrive-${job.from}-${java.lang.Long.toString(System.currentTimeMillis(), 36)}"
    val uri = "amqp:///${encodeUriComponent(job.vhost.ifEmpty { "/" })}"
    val destinationUri = "amqp:///${encodeUriComponent(job.dest.ifEmpty { "/" })}"
    client.putShovel(c, p, job.vhost, name, buildJsonObject {
        put("src-protocol", "amqp091"); put("src-uri", uri); put("src-queue", job.from)
        put("dest-protocol", "amqp091"); put("dest-uri", destinationUri); put("dest-queue", job.to)
        if (job.count == RedriveCount.All) put("src-delete-after", "queue-length") else put("src-delete-after", count)
        put("ack-mode", "on-confirm")
    })
    val started = System.currentTimeMillis()
    try {
        while (true) {
            delay(timing.pollMs)
            val shovels = try { client.listShovels(c, p, job.vhost) } catch (e: CancellationException) { throw e } catch (e: Exception) { null }
            val mine = shovels?.firstOrNull { (it as? JsonObject)?.str("name") == name } as? JsonObject
            if (shovels != null && (mine == null || mine.str("state") == "terminated")) break
            if (System.currentTimeMillis() - started > timing.maxWaitMs || !currentCoroutineContext().isActive) {
                result.error = "the shovel did not finish within ${Math.round(timing.maxWaitMs / 1000.0)} s; it was stopped (moved messages are safe)"
                break
            }
        }
    } finally {
        withContext(NonCancellable) {
            try {
                client.deleteShovel(c, p, job.vhost, name)
            } catch (e: Exception) {
                result.error = "${if (result.error != null) result.error + "; " else ""}could not delete shovel \"$name\": ${message(e)}"
            }
        }
    }
    val after = try { client.getQueue(c, p, job.vhost, job.from) as? JsonObject } catch (e: CancellationException) { throw e } catch (e: Exception) { null }
    result.moved = (if (after != null) maxOf(0, minOf(count, ready - num(after["messages_ready"]))) else count).toInt()
    return result
}
