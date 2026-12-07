// Message tools: the publish/peek/purge/deleteQueue/declareQueue/closeConnection handlers of
// ui/src/worker.ts, plus ui/src/handlers/index.ts (redrive, redrive targets, search fetch, peekAnswer)
// and ui/src/handlers/redrive.ts (DLQ redrive by dynamic shovel or get + republish).
package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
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
            service.mutate(if (requeue) "Get messages" else "Get messages (ack, remove)") { c ->
                // Payloads are trimmed to keep the answer under the 1 MiB cap (see peekAnswer).
                peekAnswer(service.client.getMessages(c.config, c.password, vhost, queue, count, requeue), requeue)
            }
        }
        registry.handle("rmq.purge") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            service.mutate("Purge of \"$queue\"") { c -> service.client.purgeQueue(c.config, c.password, vhost, queue); ok }
        }
        registry.handle("rmq.deleteQueue") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val opts = DeleteQueueOptions(ifEmpty = input["ifEmpty"] == JsonPrimitive(true), ifUnused = input["ifUnused"] == JsonPrimitive(true))
            service.mutate("Delete of \"$queue\"") { c -> service.client.deleteQueue(c.config, c.password, vhost, queue, opts); ok }
        }
        registry.handle("rmq.declareQueue") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val name = text(input["name"], "name")
            val args = record(input["arguments"], "arguments", ::isHeaderValue)
            service.mutate("Declare of \"$name\"") { c ->
                service.client.declareQueue(c.config, c.password, vhost, name, DeclareQueueInput(
                    durable = input["durable"] != JsonPrimitive(false),
                    auto_delete = input["autoDelete"] == JsonPrimitive(true),
                    arguments = args ?: JsonObject(emptyMap()),
                ))
                ok
            }
        }
        registry.handle("rmq.closeConnection") { raw ->
            val name = text(raw.asInput()["name"], "name")
            service.mutate("Close connection") { c -> service.client.closeConnection(c.config, c.password, name); ok }
        }
        registry.handle("rmq.redriveTargets") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            redriveTargets(service, vhost, queue)
        }
        registry.handle("rmq.redrive") { raw -> redrive(service, raw.asInput()) }
        registry.handle("rmq.searchFetch") { raw ->
            val input = raw.asInput()
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val count = clamp(input["count"], 1, MAX_SEARCH_FETCH, 1)
            // Requeue only: these messages go back to the queue (marked redelivered).
            service.mutate("Fetch for search") { c ->
                val truncate = maxOf(512, SEARCH_PAYLOAD_BUDGET / count)
                val raw = service.client.getMessages(c.config, c.password, vhost, queue, count, true, GetMessagesOptions(max = MAX_SEARCH_FETCH, truncate = truncate))
                peekAnswer(raw, true)
            }
        }
    }
}

private fun JsonElement?.asInput(): JsonObject = this as? JsonObject ?: JsonObject(emptyMap())

private fun isHeaderValue(v: JsonElement) = v is JsonPrimitive && v != JsonNull
private fun isPropertyValue(v: JsonElement) = v is JsonPrimitive && v != JsonNull && (v.isString || v.booleanOrNull == null)

/**
 * The rmq.publish handler (also for the MCP server): validates [input] (TS `PublishRequest`), then
 * publishes `repeat` copies one after another. Answers `{ sent, routed, unrouted }`. A failure after
 * the first copy says how many were sent: "Sent N of M messages, then: …".
 */
suspend fun publishMessages(service: RabbitService, input: JsonObject): JsonObject {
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
    return service.mutate(if (repeat == 1) "Publish" else "Publish $repeat messages") { c ->
        var sent = 0
        var routed = 0
        for (i in 0 until repeat) {
            try {
                val answer = service.client.publish(c.config, c.password, request)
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

private data class RedriveJob(val vhost: String, val from: String, val to: String, val count: RedriveCount, val stripXDeath: Boolean)

/**
 * The rmq.redrive handler (also for the MCP server): validates [request] (TS `RedriveRequest`:
 * vhost, from, to, count = "all" or 1–10000, stripXDeath) and runs one redrive under the readOnly
 * guard. Answers a `RedriveResult`.
 */
suspend fun redrive(service: RabbitService, request: JsonObject, timing: RedriveTiming = RedriveTiming()): JsonObject {
    val vhost = text(request["vhost"], "vhost", true)
    val from = text(request["from"], "from")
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
    val result = service.mutate("Redrive from \"$from\" to \"$to\"") { c ->
        runRedrive(service.client, c.config, c.password, RedriveJob(vhost, from, to, count, stripXDeath), timing)
    }
    return RmqJson.encodeToJsonElement(RedriveResult.serializer(), result).jsonObject
}

/** `String(n)` for a JSON number: 3 and 3.0 are "3", 1.5 is "1.5". */
private fun jsString(n: JsonPrimitive): String {
    val d = n.doubleOrNull ?: return n.content
    return if (d.isFinite() && d == kotlin.math.floor(d) && kotlin.math.abs(d) < 1e21) java.math.BigDecimal(d).toBigInteger().toString() else n.content
}

/** The vhost's other queues and the detected redrive target of a DLQ (read only, no readOnly guard). */
suspend fun redriveTargets(service: RabbitService, vhost: String, queue: String): JsonObject {
    val c = service.connection()
    val targets = try {
        redriveTargets(service.client, c.config, c.password, vhost, queue)
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        throw mapError("Redrive targets", e)
    }
    return RmqJson.encodeToJsonElement(RedriveTargets.serializer(), targets).jsonObject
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
    if (job.from == job.to) throw failure("invalid_params", "Source and target are the same queue.")
    // Both queues must exist: an unroutable publish would drop the message.
    client.getQueue(c, p, job.vhost, job.to)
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
                val answer = client.publishRaw(c, p, job.vhost, "", job.to, outgoing(m, job.stripXDeath), payloadOf(m), encodingOf(m))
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
    client.putShovel(c, p, job.vhost, name, buildJsonObject {
        put("src-protocol", "amqp091"); put("src-uri", uri); put("src-queue", job.from)
        put("dest-protocol", "amqp091"); put("dest-uri", uri); put("dest-queue", job.to)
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
