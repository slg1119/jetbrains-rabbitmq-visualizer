package io.github.slg1119.rabbitmq.domain

// Port of ui/src/tap.ts (Orca plugin v1.2.0). Live tap engine: copies the messages flowing to an
// exchange or queue without touching its consumers. A temporary queue orca.tap.<hex> gets the same
// bindings as the target and is drained with the Management API get (ack_requeue_false). The broker
// deletes it on its own after 60 s without a get (x-expires), so a crashed IDE leaves nothing behind.
// The broker calls come in through TapApi so tests can stand in for it. Idle expiry runs as a
// coroutine on the service scope.

import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.client.DeclareQueueInput
import io.github.slg1119.rabbitmq.client.GetMessagesOptions
import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.service.TapEngine
import kotlinx.coroutines.*
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.security.SecureRandom
import kotlin.math.floor
import kotlin.math.max
import kotlin.math.min

const val MAX_TAPS = 3
const val DEFAULT_TAP_POLL = 50
const val MAX_TAP_POLL = 200
const val TAP_TRUNCATE = 50_000
/** Payload bytes one poll answer aims for (Orca caps an answer at 1 MiB). */
const val TAP_PAYLOAD_BUDGET = 640 * 1024
const val TAP_IDLE_MS = 10 * 60_000L
const val TAP_QUEUE_PREFIX = "orca.tap."
val TAP_ARGUMENTS: JsonObject = buildJsonObject {
    put("x-expires", 60_000)
    put("x-max-length", 1000)
    put("x-overflow", "drop-head")
    put("x-queue-type", "classic")
}

// ---------------------------------------------------------------------------
// Wire shapes (ui/src/protocol-tap.ts)

@Serializable
data class TapTarget(
    val vhost: String, val exchange: String? = null, val queue: String? = null, val routingKey: String? = null,
    /** "firehose" copies through amq.rabbitmq.trace (vhost tracing) instead of a binding; panel only, needs confirmFirehose. */
    val mode: String? = null, val confirmFirehose: Boolean? = null
)

@Serializable
data class TapStartResult(val tapId: String, val queue: String, val bindings: Int)

@Serializable
data class TapMessage(
    val seq: Long,
    val ts: Long,
    val exchange: String,
    val routingKey: String,
    val redelivered: Boolean,
    val properties: JsonObject,
    val payload: String,
    val payloadEncoding: String,
    val bytes: Long,
    val truncated: Boolean
)

@Serializable
data class TapPollResult(val messages: List<TapMessage>, val dropped: Long, val active: Boolean)

/** `queue` is the tap's own orca.tap.* queue; a queue target's name is in `targetQueue`. */
@Serializable
data class TapInfo(
    val vhost: String,
    val tapId: String,
    val queue: String,
    val startedAt: Long,
    val exchange: String? = null,
    val targetQueue: String? = null,
    val routingKey: String? = null,
    val mode: String? = null
)

@Serializable
data class TapList(val taps: List<TapInfo>)

@Serializable
data class TapOk(val ok: Boolean = true)

/** Tap error codes: not_permitted, unsupported, limit, not_found, invalid_params. */
fun tapError(code: String, message: String) = RpcError(code, message)

data class TapBinding(val source: String, val routingKey: String, val arguments: JsonObject)

/** The broker calls a tap needs; `clientApi` makes the real one. */
interface TapApi {
    suspend fun exchange(vhost: String, name: String): JsonObject?
    suspend fun exchangeBindings(vhost: String, name: String): List<JsonObject>
    suspend fun queueBindings(vhost: String, name: String): List<JsonObject>
    suspend fun declare(vhost: String, name: String, args: JsonObject, durable: Boolean)
    suspend fun bind(vhost: String, exchange: String, queue: String, routingKey: String, args: JsonObject)
    suspend fun get(vhost: String, queue: String, count: Int, truncate: Int): List<JsonObject>
    suspend fun queue(vhost: String, name: String): JsonObject?
    suspend fun remove(vhost: String, name: String)
    /** The vhost's tracing flag (firehose mode only). */
    suspend fun tracing(vhost: String): Boolean = false
    suspend fun setTracing(vhost: String, on: Boolean) {}
}

fun clientApi(client: ManagementClient, c: Config, p: String): TapApi = object : TapApi {
    override suspend fun exchange(vhost: String, name: String) = client.getExchange(c, p, vhost, name) as? JsonObject
    override suspend fun exchangeBindings(vhost: String, name: String) = client.listExchangeBindings(c, p, vhost, name).filterIsInstance<JsonObject>()
    override suspend fun queueBindings(vhost: String, name: String) = client.listQueueBindings(c, p, vhost, name).filterIsInstance<JsonObject>()
    override suspend fun declare(vhost: String, name: String, args: JsonObject, durable: Boolean) =
        client.declareQueue(c, p, vhost, name, DeclareQueueInput(durable = durable, auto_delete = false, arguments = args))
    override suspend fun bind(vhost: String, exchange: String, queue: String, routingKey: String, args: JsonObject) =
        client.bindQueue(c, p, vhost, exchange, queue, routingKey, args)
    override suspend fun get(vhost: String, queue: String, count: Int, truncate: Int) =
        client.getMessages(c, p, vhost, queue, count, false, GetMessagesOptions(max = MAX_TAP_POLL, truncate = truncate)).filterIsInstance<JsonObject>()
    override suspend fun queue(vhost: String, name: String) = client.getQueue(c, p, vhost, name) as? JsonObject
    override suspend fun remove(vhost: String, name: String) = client.deleteQueue(c, p, vhost, name)
    override suspend fun tracing(vhost: String) = ((client.getVhost(c, p, vhost) as? JsonObject)?.get("tracing") as? JsonPrimitive)?.content == "true"
    override suspend fun setTracing(vhost: String, on: Boolean) = client.setVhostTracing(c, p, vhost, on)
}

private fun str(v: JsonElement?): String = (v as? JsonPrimitive)?.takeIf { it.isString }?.content ?: ""
private fun num(v: JsonElement?): Double = finiteNumber(v) ?: 0.0
private fun obj(v: JsonElement?): JsonObject = v as? JsonObject ?: JsonObject(emptyMap())
private fun is404(e: Throwable) = e is ApiError && e.status == 404
private val secureRandom = SecureRandom()
private fun randomHex(): String = ByteArray(4).also(secureRandom::nextBytes).joinToString("") { "%02x".format(it.toInt() and 0xff) }
private fun isDefaultExchange(name: String) = name == "" || name == "amq.default"
private fun hasHeaderMatch(args: JsonObject) = args.keys.any { !it.startsWith("x-") }

private fun dedupe(bindings: List<TapBinding>): List<TapBinding> {
    val seen = HashSet<String>()
    return bindings.filter { b -> seen.add(JsonArray(listOf(JsonPrimitive(b.source), JsonPrimitive(b.routingKey), b.arguments)).toString()) }
}

/** A headers-exchange match given as JSON in the routing-key box: needs at least one header besides x-*. */
private fun headerPattern(text: String?): JsonObject? {
    if (text == null || text.isBlank()) return null
    val parsed = try { RmqJson.parseToJsonElement(text) } catch (_: Exception) { return null }
    val args = obj(parsed)
    return if (hasHeaderMatch(args)) args else null
}

/**
 * The bindings that copy what reaches the target. Exchange: the given routing key, else what the
 * exchange type routes (# for topic, '' for fanout, the existing binding keys for direct and other
 * types, the existing binding arguments for headers). Queue: every binding of the queue except the
 * default exchange's.
 */
suspend fun tapBindings(api: TapApi, target: TapTarget): List<TapBinding> {
    val vhost = target.vhost
    val exchange = target.exchange
    if (exchange != null) {
        if (isDefaultExchange(exchange)) {
            throw tapError("unsupported", "The default exchange cannot be tapped: it delivers by queue name and accepts no extra bindings. Read the queue with Get messages instead, have producers publish through a named exchange bound to the queue, or use firehose mode, which turns on tracing for this vhost while the tap runs.")
        }
        val info = api.exchange(vhost, exchange)
        val type = str(info?.get("type"))
        val key = target.routingKey
        suspend fun existing() = api.exchangeBindings(vhost, exchange).map { TapBinding(exchange, str(it["routing_key"]), obj(it["arguments"])) }
        if (type == "headers") {
            val pattern = headerPattern(key)
            if (pattern != null) return listOf(TapBinding(exchange, "", pattern))
            if (key != null && key.isNotBlank()) throw tapError("unsupported", "For a headers exchange, give the match as JSON, e.g. {\"x-match\":\"any\",\"type\":\"order\"}, or leave it empty to copy the existing bindings.")
            val copied = dedupe(existing().map { it.copy(routingKey = "") }).filter { hasHeaderMatch(it.arguments) }
            if (copied.isEmpty()) throw tapError("unsupported", "Headers exchange \"$exchange\" has no bindings with header patterns to copy. Give a match as JSON, e.g. {\"x-match\":\"any\",\"type\":\"order\"}.")
            return copied
        }
        if (type == "fanout") return listOf(TapBinding(exchange, "", JsonObject(emptyMap())))
        if (key != null && key != "") return listOf(TapBinding(exchange, key, JsonObject(emptyMap())))
        if (type == "topic") return listOf(TapBinding(exchange, "#", JsonObject(emptyMap())))
        val copied = dedupe(existing())
        if (copied.isEmpty()) {
            val kind = if (type == "direct") "Direct" else "\"${type.ifEmpty { "unknown" }}\""
            throw tapError("unsupported", "$kind exchange \"$exchange\" has no bindings to copy. Give a routing key.")
        }
        return copied
    }
    val queue = target.queue ?: ""
    val all = api.queueBindings(vhost, queue)
    val copied = dedupe(all.filter { !isDefaultExchange(str(it["source"])) }.map { TapBinding(str(it["source"]), str(it["routing_key"]), obj(it["arguments"])) })
    if (copied.isEmpty()) {
        throw tapError("unsupported", "Queue \"$queue\" only receives messages published straight to it through the default exchange, which accepts no extra bindings, so they cannot be copied. Read it with Get messages instead, have producers publish through a named exchange bound to the queue (the tap then works), or use firehose mode, which turns on tracing for this vhost while the tap runs.")
    }
    return copied
}

// ---------------------------------------------------------------------------
// Firehose mode: RabbitMQ's tracer republishes every message to amq.rabbitmq.trace with the key
// publish.<exchange> (publish. for the default exchange) and the original routing in its headers.

const val TRACE_EXCHANGE = "amq.rabbitmq.trace"

/** Which trace messages a firehose tap keeps: all for an exchange, those routed to the queue for a queue. */
data class FirehoseFilter(val queue: String? = null, val routingKey: String? = null)

/** The trace binding for a target, and the client-side filter its messages need. */
fun firehoseBinding(target: TapTarget): Pair<TapBinding, FirehoseFilter> {
    val exchange = target.exchange
    if (exchange != null) {
        val name = if (isDefaultExchange(exchange)) "" else exchange
        val key = target.routingKey
        return TapBinding(TRACE_EXCHANGE, "publish.$name", JsonObject(emptyMap())) to (if (!key.isNullOrEmpty()) FirehoseFilter(routingKey = key) else FirehoseFilter())
    }
    // A queue that needs firehose is fed by the default exchange, whose trace key is "publish.".
    return TapBinding(TRACE_EXCHANGE, "publish.", JsonObject(emptyMap())) to FirehoseFilter(queue = target.queue)
}

private fun strings(v: JsonElement?): List<String> = (v as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.takeIf { p -> p.isString }?.content } ?: emptyList()

/** Whether a trace message passes the filter: routed to the queue, or published with the routing key. */
fun traceMatches(m: JsonObject, filter: FirehoseFilter): Boolean {
    val headers = obj(obj(m["properties"])["headers"])
    if (filter.queue != null) {
        val routed = strings(headers["routed_queues"])
        return if (routed.isNotEmpty()) filter.queue in routed else filter.queue in strings(headers["routing_keys"])
    }
    if (filter.routingKey != null) return filter.routingKey in strings(headers["routing_keys"])
    return true
}

/** A trace message as the original message: exchange, routing key and properties from the trace headers. */
fun fromTraceMessage(m: JsonObject, seq: Long, now: Long): TapMessage {
    val headers = obj(obj(m["properties"])["headers"])
    val original = JsonObject(m + mapOf(
        "exchange" to JsonPrimitive(str(headers["exchange_name"])),
        "routing_key" to JsonPrimitive(strings(headers["routing_keys"]).firstOrNull() ?: ""),
        "properties" to obj(headers["properties"]),
        "redelivered" to JsonPrimitive(false)
    ))
    return toTapMessage(original, seq, now)
}

/** One message from /get as the panel sees it. */
fun toTapMessage(m: JsonObject, seq: Long, now: Long): TapMessage {
    val properties = obj(m["properties"])
    val stamp = num(properties["timestamp"])
    val payloadEncoding = if (str(m["payload_encoding"]) == "base64") "base64" else "string"
    val payload = str(m["payload"])
    val bytes = num(m["payload_bytes"])
    return TapMessage(
        seq = seq,
        // AMQP timestamps are seconds; a producer that wrote milliseconds is taken as is.
        ts = if (stamp > 0) (if (stamp < 1e11) stamp * 1000 else stamp).toLong() else now,
        exchange = str(m["exchange"]), routingKey = str(m["routing_key"]), redelivered = m["redelivered"] == JsonPrimitive(true),
        properties = properties, payload = payload, payloadEncoding = payloadEncoding, bytes = bytes.toLong(),
        truncated = looksTruncated(payload, payloadEncoding, bytes.toLong())
    )
}

// ---------------------------------------------------------------------------
// Answer sizing uses the shared PeekMessage representation.
private fun fit(messages: List<TapMessage>): List<TapMessage> {
    val fitted = fitMessages(messages.map { m ->
        PeekMessage(m.payload, m.payloadEncoding, m.bytes, m.redelivered,
            m.exchange, m.routingKey, m.properties, 0, m.truncated.takeIf { it })
    })
    return messages.zip(fitted) { m, peek ->
        m.copy(payload = peek.payload, truncated = peek.payloadTruncated == true)
    }
}

// ---------------------------------------------------------------------------
// Engine

/**
 * The service's taps: the panel handlers, the MCP tool and shutdown share one instance
 * (`service.taps`, see handlers/TapHandlers.kt `RabbitService.tapEngine`).
 */
class DefaultTapEngine(
    private val scope: CoroutineScope,
    private val now: () -> Long = System::currentTimeMillis,
    private val idleMs: Long = TAP_IDLE_MS,
    private val maxTaps: Int = MAX_TAPS,
    private val random: () -> String = ::randomHex,
    private val log: ((String) -> Unit)? = null
) : TapEngine {
    /** Firehose mode: the vhost's tracing flag before any firehose tap, and the filter for trace messages. */
    private class Firehose(val previous: Boolean, val filter: FirehoseFilter)

    private class Tap(val info: TapInfo, val api: TapApi, val firehose: Firehose? = null) {
        var seq = 0L
        var taken = 0L
        var droppedSeen = 0L
        var busy = false
        var idle: Job? = null
    }

    private val lock = Any()
    private val taps = LinkedHashMap<String, Tap>()
    private var starting = 0

    private fun touch(tap: Tap) {
        synchronized(lock) {
            tap.idle?.cancel()
            tap.idle = scope.launch {
                delay(idleMs)
                withContext(NonCancellable) {
                    log?.invoke("Live tap ${tap.info.queue} stopped after ${Math.round(idleMs / 60_000.0)} min without a poll.")
                    try { stop(tap.info.tapId) } catch (_: Exception) {}
                }
            }
        }
    }

    private fun firehoseRunning(vhost: String) = synchronized(lock) { taps.values.any { it.firehose != null && it.info.vhost == vhost } }

    private fun forget(tap: Tap) {
        synchronized(lock) {
            tap.idle?.cancel()
            taps.remove(tap.info.tapId)
        }
    }

    /** Declares the tap queue (classic, transient, self-expiring) and copies the target's bindings. */
    suspend fun start(input: TapTarget, api: TapApi): TapStartResult {
        val target = normalizeTarget(RmqJson.encodeToJsonElement(TapTarget.serializer(), input))
        synchronized(lock) {
            if (taps.size + starting >= maxTaps) throw tapError("limit", "At most $maxTaps live taps can run at once; stop one first.")
            starting++
        }
        try {
            val firehose = if (target.mode == "firehose") firehoseBinding(target) else null
            val bindings = try { if (firehose != null) listOf(firehose.first) else tapBindings(api, target) } catch (e: ApiError) {
                if (e.status == 404) {
                    val what = if (target.exchange != null) "Exchange \"${target.exchange}\"" else "Queue \"${target.queue}\""
                    throw tapError("not_found", "$what was not found in vhost \"${target.vhost.ifEmpty { "/" }}\".")
                }
                throw e
            }
            val tapId = synchronized(lock) {
                var id = random()
                while (id in taps) id = random()
                id
            }
            val queue = TAP_QUEUE_PREFIX + tapId
            var previous = false
            if (firehose != null) {
                // A firehose tap already running on this vhost knows the setting from before any of ours.
                val sibling = synchronized(lock) { taps.values.firstOrNull { it.firehose != null && it.info.vhost == target.vhost } }
                previous = sibling?.firehose?.previous ?: api.tracing(target.vhost)
                if (sibling == null && !previous) api.setTracing(target.vhost, true)
            }
            suspend fun undoTracing() {
                if (firehose != null && !previous && !firehoseRunning(target.vhost)) withContext(NonCancellable) { try { api.setTracing(target.vhost, false) } catch (_: Exception) {} }
            }
            try { declareTapQueue(api, target.vhost, queue) } catch (e: Exception) { undoTracing(); throw e }
            try {
                for (b in bindings) api.bind(target.vhost, b.source, queue, b.routingKey, b.arguments)
            } catch (e: Exception) {
                withContext(NonCancellable) { try { api.remove(target.vhost, queue) } catch (_: Exception) {} }
                undoTracing()
                throw e
            }
            val info = TapInfo(
                vhost = target.vhost, tapId = tapId, queue = queue, startedAt = now(),
                exchange = target.exchange, targetQueue = if (target.exchange == null) target.queue else null,
                routingKey = target.routingKey, mode = if (firehose != null) "firehose" else null
            )
            val tap = Tap(info, api, firehose?.let { Firehose(previous, it.second) })
            synchronized(lock) { taps[tapId] = tap }
            touch(tap)
            return TapStartResult(tapId, queue, bindings.size)
        } finally {
            synchronized(lock) { starting-- }
        }
    }

    /** Takes what the tap queue holds (it is the tap's own copy, so it is removed). */
    suspend fun poll(tapId: String, max: Double? = null): TapPollResult {
        val tap = synchronized(lock) { taps[tapId] } ?: throw tapError("not_found", "Live tap $tapId is not running (it was stopped or expired).")
        touch(tap)
        synchronized(lock) {
            if (tap.busy) return TapPollResult(emptyList(), 0, true)
            tap.busy = true
        }
        try {
            val asked = if (max != null && max.isFinite()) max else DEFAULT_TAP_POLL.toDouble()
            val count = max(1.0, min(MAX_TAP_POLL.toDouble(), floor(asked))).toInt()
            val truncate = min(TAP_TRUNCATE, max(512, TAP_PAYLOAD_BUDGET / count))
            val raw = try { tap.api.get(tap.info.vhost, tap.info.queue, count, truncate) } catch (e: ApiError) {
                if (e.status != 404) throw e
                forget(tap)
                return TapPollResult(emptyList(), 0, false)
            }
            val at = now()
            val fh = tap.firehose
            val kept = if (fh != null) raw.filter { traceMatches(it, fh.filter) } else raw
            val messages = fit(kept.map { if (fh != null) fromTraceMessage(it, ++tap.seq, at) else toTapMessage(it, ++tap.seq, at) })
            tap.taken += raw.size
            val remaining = num(raw.lastOrNull()?.get("message_count"))
            val dropped = if (raw.size >= count || remaining > 0) droppedSince(tap) else 0L
            return TapPollResult(messages, dropped, true)
        } finally {
            synchronized(lock) { tap.busy = false }
        }
    }

    /**
     * Messages x-max-length dropped since the last report, best effort. Checked only when the tap
     * queue has a backlog (only then can it reach its length limit). The stats are a sample
     * (published into the queue minus still in it = taken by us or dropped), possibly seconds old
     * while `taken` is current, so this can only under-count; a later poll catches up.
     */
    private suspend fun droppedSince(tap: Tap): Long {
        val stats = try { tap.api.queue(tap.info.vhost, tap.info.queue) } catch (e: CancellationException) { throw e } catch (_: Exception) { null } ?: return 0
        val published = num(obj(stats["message_stats"])["publish"])
        val estimate = published - num(stats["messages"]) - tap.taken
        val fresh = max(0.0, estimate - tap.droppedSeen).toLong()
        tap.droppedSeen += fresh
        return fresh
    }

    /** Deletes the tap queue; one already gone is fine. */
    suspend fun stop(tapId: String): TapOk {
        val tap = synchronized(lock) { taps[tapId] } ?: return TapOk()
        forget(tap)
        var failure: RpcError? = null
        try { tap.api.remove(tap.info.vhost, tap.info.queue) } catch (e: CancellationException) { throw e } catch (e: Exception) {
            if (!is404(e)) failure = RpcError("action_failed", "Could not delete ${tap.info.queue} (the broker removes it within 60 s on its own): ${e.message}")
        }
        // Tracing goes back off only if this plugin turned it on and no other firehose tap still needs it.
        val fh = tap.firehose
        if (fh != null && !fh.previous && !firehoseRunning(tap.info.vhost)) {
            try { tap.api.setTracing(tap.info.vhost, false) } catch (e: CancellationException) { throw e } catch (e: Exception) {
                if (failure == null) failure = RpcError("action_failed", "Could not turn tracing off for vhost \"${tap.info.vhost.ifEmpty { "/" }}\"; turn it off in the Admin tab: ${e.message}")
            }
        }
        if (failure != null) throw failure
        return TapOk()
    }

    fun list(): TapList = TapList(synchronized(lock) { taps.values.map { it.info.copy() } })

    fun size(): Int = synchronized(lock) { taps.size }

    /** Stops every tap and deletes every orca.tap.* queue it created (shutdown, profile switch). */
    override suspend fun stopAll() {
        val ids = synchronized(lock) { taps.keys.toList() }
        withContext(NonCancellable) {
            coroutineScope {
                ids.map { id -> launch { try { stop(id) } catch (_: Exception) {} } }
            }
        }
    }
}

private suspend fun declareTapQueue(api: TapApi, vhost: String, queue: String) {
    // Transient with a marker argument first; a broker that rejects the marker gets the plain
    // arguments, and one that refuses transient non-exclusive queues (deprecated in RabbitMQ 4) a
    // durable queue: x-expires removes it either way.
    val marked = JsonObject(TAP_ARGUMENTS + ("x-orca-tap" to JsonPrimitive(true)))
    val attempts = listOf(marked to false, TAP_ARGUMENTS to false, TAP_ARGUMENTS to true)
    for ((i, attempt) in attempts.withIndex()) {
        try { return api.declare(vhost, queue, attempt.first, attempt.second) } catch (e: ApiError) {
            val refused = e.status == 400 || e.status == 406
            if (!refused || i == attempts.size - 1) throw e
        }
    }
}

private fun invalid(message: String) = tapError("invalid_params", message)

/** Checks a TapTarget: a vhost and exactly one of exchange / queue. */
fun normalizeTarget(input: JsonElement?): TapTarget {
    val t = obj(input)
    val vhost = t["vhost"]
    if (!(vhost is JsonPrimitive && vhost.isString)) throw invalid("vhost must be a string.")
    val exchange = t["exchange"]
    val queue = t["queue"]
    val routing = t["routingKey"]
    val hasExchange = exchange != null && exchange != JsonNull
    val hasQueue = queue != null && queue != JsonNull
    if (hasExchange == hasQueue) throw invalid("Give exactly one of exchange or queue.")
    val routingIsString = routing is JsonPrimitive && routing.isString
    if (routing != null && routing != JsonNull && !routingIsString) throw invalid("routingKey must be a string.")
    val routingKey = if (routingIsString) (routing as JsonPrimitive).content else null
    val modeEl = t["mode"]
    val mode = (modeEl as? JsonPrimitive)?.takeIf { it.isString }?.content
    if (modeEl != null && modeEl != JsonNull && mode != "binding" && mode != "firehose") throw invalid("mode must be 'binding' or 'firehose'.")
    val firehose = mode == "firehose"
    if (firehose && (t["confirmFirehose"] as? JsonPrimitive)?.content != "true") throw invalid("Firehose needs confirmation: it turns on tracing for the whole vhost and slows publishing while on.")
    val fm = if (firehose) "firehose" else null
    val fc = if (firehose) true else null
    if (hasExchange) {
        if (!(exchange is JsonPrimitive && exchange.isString)) throw invalid("exchange must be a string.")
        return TapTarget(vhost = vhost.content, exchange = exchange.content, routingKey = routingKey, mode = fm, confirmFirehose = fc)
    }
    if (!(queue is JsonPrimitive && queue.isString) || queue.content.isBlank()) throw invalid("queue must be a non-empty string.")
    if (queue.content.startsWith(TAP_QUEUE_PREFIX)) throw tapError("unsupported", "That queue is a live tap itself.")
    return TapTarget(vhost = vhost.content, queue = queue.content, mode = fm, confirmFirehose = fc)
}

/** Encodes a tap answer with the shared JSON settings (optional fields omitted). */
fun <T> encodeTap(serializer: kotlinx.serialization.KSerializer<T>, value: T): JsonElement = RmqJson.encodeToJsonElement(serializer, value)
