// Pure helpers for redrive, message search and publish templates/history.
// Port of ui/src/message-tools.ts: shared by the handlers; no HTTP, no IDE imports.
package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.Base64
import java.util.regex.PatternSyntaxException

// ---------------------------------------------------------------------------
// DLQ redrive

const val MAX_REDRIVE = 10_000
const val REDRIVE_BATCH = 50

/** A whole number 1–10,000, or every message ("all"). */
sealed interface RedriveCount {
    data object All : RedriveCount
    data class Count(val n: Int) : RedriveCount
}

@Serializable
data class RedriveResult(
    /** Messages now in the target queue. */
    var moved: Int = 0,
    /** Messages taken from the source that did not reach the target (they were sent back to the source when possible). */
    var failed: Int = 0,
    /** Of `failed`, how many went back to the source queue. */
    var returned: Int = 0,
    /** "shovel", "republish" or (SQS) "move-task". */
    val method: String,
    /** Why the move stopped early, if it did. */
    var error: String? = null,
    /** SQS: the started message move task. */
    val taskHandle: String? = null,
)

@Serializable
data class RedriveTargets(
    /** Other queues of the vhost, sorted. */
    val queues: List<String>,
    /** The detected source queue, or null. */
    val suggested: String?,
    /** How it was detected: "dead-letter-routing-key", "name" or null. */
    val reason: String?,
    /** Whether the shovel plugin is enabled (redrive without x-death stripping then runs broker-side). */
    val shovel: Boolean,
)

data class DlqQueueInfo(val name: String, val vhost: String? = null, val arguments: JsonElement? = null)
data class DlqSource(val name: String, val reason: String)

private val DLQ_SUFFIX = Regex("([.\\-_](dlq|dlx|dead|dead-letter|deadletter))$", RegexOption.IGNORE_CASE)

/**
 * The queue a DLQ's messages came from: first a queue in the same vhost whose
 * `x-dead-letter-routing-key` argument names this queue, else the name without a DLQ suffix
 * (`jobs.dlq` → `jobs`).
 */
fun detectDlqSource(queues: List<DlqQueueInfo>, vhost: String, dlq: String): DlqSource? {
    val same = queues.filter { it.name != dlq && (it.vhost == null || it.vhost == vhost) }
    val byKey = same.find { q -> (q.arguments as? JsonObject)?.get("x-dead-letter-routing-key") == JsonPrimitive(dlq) }
    if (byKey != null) return DlqSource(byKey.name, "dead-letter-routing-key")
    val base = DLQ_SUFFIX.replaceFirst(dlq, "")
    if (base != dlq) {
        val byName = same.find { it.name == base }
        if (byName != null) return DlqSource(byName.name, "name")
    }
    return null
}

private val DEATH_HEADER = Regex("^x-(death|first-death-.+|last-death-.+)$")

/** A copy of message properties without x-death / x-first-death-* / x-last-death-* headers. */
fun stripDeathHeaders(properties: JsonObject): JsonObject {
    val headers = properties["headers"] as? JsonObject ?: return JsonObject(properties.toMap())
    val kept = headers.filterKeys { !DEATH_HEADER.matches(it) }
    val rest = properties.filterKeys { it != "headers" }
    return JsonObject(if (kept.isNotEmpty()) rest + ("headers" to JsonObject(kept)) else rest)
}

fun hasDeathHeaders(properties: JsonObject): Boolean =
    (properties["headers"] as? JsonObject)?.keys?.any { DEATH_HEADER.matches(it) } == true

/** "all" or a whole number 1–10,000 from the count box, or null. */
fun parseRedriveCount(text: String): RedriveCount? {
    val t = text.trim().lowercase()
    if (t == "all") return RedriveCount.All
    if (!Regex("^\\d+$").matches(t)) return null
    val n = t.toBigInteger()
    return if (n >= 1.toBigInteger() && n <= MAX_REDRIVE.toBigInteger()) RedriveCount.Count(n.toInt()) else null
}

/** How the panel words a redrive result. */
fun redriveSummary(r: RedriveResult, to: String): ToneSummary {
    val via = if (r.method == "shovel") " (broker-side shovel)" else ""
    val moved = "Moved ${r.moved} message${if (r.moved == 1) "" else "s"} to $to$via."
    if (r.failed == 0 && r.error.isNullOrEmpty()) return ToneSummary(if (r.moved != 0) "success" else "warning", if (r.moved != 0) moved else "No messages to move.")
    val lost = r.failed - r.returned
    val tail = if (lost > 0) " $lost message${if (lost == 1) "" else "s"} could not be returned to the source queue."
        else if (r.failed != 0) " ${r.returned} message${if (r.returned == 1) " was" else "s were"} returned to the source queue." else ""
    return ToneSummary(if (lost > 0) "danger" else "warning", "$moved$tail${if (!r.error.isNullOrEmpty()) " Stopped: ${r.error}" else ""}")
}

// ---------------------------------------------------------------------------
// Answer budget (Orca caps a plugin.request answer at 1 MiB)

/** Total JSON size a Get messages / search answer aims to stay under. */
private const val ANSWER_BUDGET = 900 * 1024

private fun jsonBytes(value: String): Int = utf8Bytes(JsonPrimitive(value).toString())

/** Whether a payload is already shorter than the message it came from (the server's own truncate). */
fun looksTruncated(payload: String, encoding: String, bytes: Long): Boolean {
    if (encoding == "base64") {
        val clean = payload.replace(Regex("\\s+"), "")
        val pad = if (clean.endsWith("==")) 2 else if (clean.endsWith("=")) 1 else 0
        return clean.length.toLong() * 3 / 4 - pad < bytes
    }
    return utf8Bytes(payload) < bytes
}

fun looksTruncated(m: PeekMessage): Boolean = looksTruncated(m.payload, m.encoding, m.bytes)

/**
 * Trims payloads so `{ messages, remaining }` serializes under `budget` bytes. Small payloads stay
 * whole; the space left is shared evenly among the large ones (water-filling). Trimmed messages, and
 * ones the server already cut, get `payloadTruncated: true`; `bytes` keeps the original size.
 */
fun fitMessages(messages: List<PeekMessage>, budget: Int = ANSWER_BUDGET): List<PeekMessage> {
    val marked = messages.map { if (looksTruncated(it)) it.copy(payloadTruncated = true) else it }
    val sizes = marked.map { jsonBytes(it.payload) }
    val overhead = utf8Bytes(RmqJson.encodeToString(PeekResult.serializer(),
        PeekResult(marked.map { it.copy(payload = "", payloadTruncated = true) }, 9007199254740991L)))
    if (overhead.toLong() + sizes.sumOf { it.toLong() } <= budget) return marked
    // Water-fill: visit payloads smallest first; each takes at most an equal share of what is left.
    var left = maxOf(0, budget - overhead)
    val caps = IntArray(marked.size)
    val order = marked.indices.sortedBy { sizes[it] }
    order.forEachIndexed { k, i ->
        caps[i] = minOf(sizes[i], left / (order.size - k))
        left -= caps[i]
    }
    return marked.mapIndexed { i, m ->
        if (caps[i] >= sizes[i]) m else m.copy(payload = trimPayload(m.payload, m.encoding, caps[i]), payloadTruncated = true)
    }
}

/** The longest prefix whose JSON string (quotes and escapes included) fits in `maxJson` bytes. */
private fun trimPayload(payload: String, encoding: String, maxJson: Int): String {
    if (maxJson <= 2) return ""
    if (encoding == "base64") {
        // Plain ASCII, no escapes: keep whole 4-character groups so it still decodes.
        return payload.replace(Regex("\\s+"), "").take((maxJson - 2) / 4 * 4)
    }
    var lo = 0
    var hi = minOf(payload.length, maxJson)
    while (lo < hi) {
        val mid = (lo + hi + 1) / 2
        if (jsonBytes(payload.substring(0, mid)) <= maxJson) lo = mid else hi = mid - 1
    }
    // Do not split a surrogate pair.
    val cut = if (lo > 0 && lo < payload.length && payload[lo - 1].isHighSurrogate()) lo - 1 else lo
    return payload.substring(0, cut)
}

// ---------------------------------------------------------------------------
// Message search

const val MAX_SEARCH_FETCH = 500
/** The worker keeps a search answer under Orca's 1 MiB answer cap by truncating payloads to share this. */
const val SEARCH_PAYLOAD_BUDGET = 640 * 1024

class Matcher(val test: (PeekMessage) -> Boolean, val error: String?, val active: Boolean)

sealed interface ParsedQuery {
    val kind: String
    data object None : ParsedQuery { override val kind = "none" }
    data class Text(val text: String) : ParsedQuery { override val kind = "text" }
    data class Pattern(val regex: Regex) : ParsedQuery { override val kind = "regex" }
    data class Error(val error: String) : ParsedQuery { override val kind = "error" }
}

/** Plain text (case-insensitive substring) or `/regex/flags`. An invalid regex matches everything and says why. */
fun parseQuery(query: String): ParsedQuery {
    val q = query.trim()
    if (q.isEmpty()) return ParsedQuery.None
    val re = Regex("^/(.+)/([a-z]*)$", RegexOption.DOT_MATCHES_ALL).find(q)
    if (re != null) {
        val flags = re.groupValues[2].replace(Regex("[gy]"), "")
        return try {
            if (flags.toSet().size != flags.length || flags.any { it !in "dimsuv" })
                throw IllegalArgumentException("Invalid flags supplied to RegExp constructor '$flags'")
            val options = buildSet {
                if ('i' in flags) { add(RegexOption.IGNORE_CASE) }
                if ('m' in flags) add(RegexOption.MULTILINE)
                if ('s' in flags) add(RegexOption.DOT_MATCHES_ALL)
            }
            ParsedQuery.Pattern(Regex(re.groupValues[1], options))
        } catch (e: PatternSyntaxException) {
            ParsedQuery.Error("Invalid regular expression: ${e.description}")
        } catch (e: IllegalArgumentException) {
            ParsedQuery.Error("Invalid regular expression: ${e.message}")
        }
    }
    return ParsedQuery.Text(q.lowercase())
}

/** The text a filter looks at: routing key, exchange, properties, headers and payload (base64 decoded when it is text). */
fun searchText(m: PeekMessage): String {
    val parts = mutableListOf(m.routingKey, m.exchange, m.properties.toString(), m.payload)
    if (m.encoding == "base64") decodeBase64Text(m.payload)?.let { parts.add(it) }
    return parts.joinToString("\n")
}

fun messageMatcher(query: String): Matcher = when (val parsed = parseQuery(query)) {
    is ParsedQuery.None -> Matcher({ true }, null, false)
    is ParsedQuery.Error -> Matcher({ true }, parsed.error, false)
    is ParsedQuery.Text -> Matcher({ searchText(it).lowercase().contains(parsed.text) }, null, true)
    is ParsedQuery.Pattern -> Matcher({ parsed.regex.containsMatchIn(searchText(it)) }, null, true)
}

private fun decodeBase64Text(payload: String): String? = try {
    val bytes = Base64.getDecoder().decode(payload.replace(Regex("\\s+"), ""))
    Charsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes)).toString().removePrefix("﻿")
} catch (e: Exception) {
    null
}

private val ISO = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

/** The JSON a panel export saves. */
fun exportMessages(vhost: String, queue: String, messages: List<PeekMessage>, filter: String, at: Long): String =
    jsonPretty(buildJsonObject {
        put("vhost", vhost)
        put("queue", queue)
        put("exportedAt", ISO.format(Instant.ofEpochMilli(at)))
        if (filter.isNotBlank()) put("filter", filter.trim())
        put("count", messages.size)
        put("messages", JsonArray(messages.map { m ->
            buildJsonObject {
                put("exchange", m.exchange)
                put("routingKey", m.routingKey)
                put("redelivered", m.redelivered)
                put("properties", m.properties)
                put("payloadBytes", m.bytes)
                put("payloadEncoding", m.encoding)
                put("payload", m.payload)
                if (m.payloadTruncated == true || looksTruncated(m)) put("truncated", true)
            }
        }))
    })

/** File-name friendly version of a queue name. */
fun safeFileName(name: String): String =
    name.replace(Regex("[^\\w.-]+"), "_").replace(Regex("^_+|_+$"), "").ifEmpty { "queue" }.take(100)

// ---------------------------------------------------------------------------
// Publish templates and history (stored by the panel in persisted atoms)

@Serializable
data class PublishFields(
    val persistent: Boolean,
    val headers: String,
    val properties: String,
    val payload: String,
    /** "string" or "base64". */
    val encoding: String,
    val routingKey: String,
)

@Serializable
data class PublishTemplate(
    val persistent: Boolean, val headers: String, val properties: String, val payload: String, val encoding: String, val routingKey: String,
    val name: String, val savedAt: Long,
)

@Serializable
data class PublishHistoryEntry(
    val persistent: Boolean, val headers: String, val properties: String, val payload: String, val encoding: String, val routingKey: String,
    val at: Long, val repeat: Int, val truncated: Boolean,
)

typealias PublishTemplateStore = Map<String, List<PublishTemplate>>
typealias PublishHistoryStore = Map<String, List<PublishHistoryEntry>>

const val GLOBAL_SCOPE = "global"
const val MAX_PUBLISH_HISTORY = 20
const val MAX_PUBLISH_HISTORY_TARGETS = 50
const val HISTORY_PAYLOAD_BYTES = 8 * 1024
const val MAX_TEMPLATES = 100

fun queueKey(vhost: String, name: String) = "queue:$vhost/$name"
fun exchangeKey(vhost: String, name: String) = "exchange:$vhost/$name"

/** Adds or replaces (same name) a template in one scope; newest first. */
fun saveTemplate(store: PublishTemplateStore, scope: String, name: String, fields: PublishFields, at: Long): PublishTemplateStore {
    val clean = name.trim()
    if (clean.isEmpty()) return store
    val rest = store[scope].orEmpty().filter { it.name != clean }
    val f = fields
    val template = PublishTemplate(f.persistent, f.headers, f.properties, f.payload, f.encoding, f.routingKey, clean, at)
    return LinkedHashMap(store).apply { put(scope, (listOf(template) + rest).take(MAX_TEMPLATES)) }
}

fun deleteTemplate(store: PublishTemplateStore, scope: String, name: String): PublishTemplateStore {
    val rest = store[scope].orEmpty().filter { it.name != name }
    return LinkedHashMap(store).apply { if (rest.isNotEmpty()) put(scope, rest) else remove(scope) }
}

data class TemplateOption(val value: String, val label: String, val scope: String, val template: PublishTemplate)

/** Templates visible for one target: its own, then global ones. Option values are `scope\u0000name`. */
fun templatesFor(store: PublishTemplateStore, target: String): List<TemplateOption> {
    val own = store[target].orEmpty().map { TemplateOption(templateValue(target, it.name), it.name, target, it) }
    val global = if (target == GLOBAL_SCOPE) emptyList()
        else store[GLOBAL_SCOPE].orEmpty().map { TemplateOption(templateValue(GLOBAL_SCOPE, it.name), "${it.name} (global)", GLOBAL_SCOPE, it) }
    return own + global
}

fun templateValue(scope: String, name: String) = "$scope\u0000$name"

data class TemplateRef(val scope: String, val name: String)

fun splitTemplateValue(value: String): TemplateRef? {
    val at = value.indexOf('\u0000')
    return if (at < 0) null else TemplateRef(value.substring(0, at), value.substring(at + 1))
}

/** Records one publish: newest first, at most 20 per target and 50 targets; payload kept to 8 KiB. */
fun recordPublish(store: PublishHistoryStore, target: String, fields: PublishFields, repeat: Int, at: Long): PublishHistoryStore {
    val (text, truncated) = truncateUtf8(fields.payload, HISTORY_PAYLOAD_BYTES)
    val f = fields
    val entry = PublishHistoryEntry(f.persistent, f.headers, f.properties, text, f.encoding, f.routingKey, at, repeat, truncated)
    val next = LinkedHashMap(store).apply { put(target, (listOf(entry) + store[target].orEmpty()).take(MAX_PUBLISH_HISTORY)) }
    val targets = next.keys.toList()
    if (targets.size > MAX_PUBLISH_HISTORY_TARGETS) {
        fun newest(k: String) = next[k]?.firstOrNull()?.at ?: 0
        targets.sortedBy { newest(it) }.take(targets.size - MAX_PUBLISH_HISTORY_TARGETS).forEach { next.remove(it) }
    }
    return next
}

/** One line of payload for a list: whitespace collapsed, at most 80 characters. */
fun payloadPreview(payload: String, max: Int = 80): String {
    val flat = payload.replace(Regex("\\s+"), " ").trim()
    if (flat.isEmpty()) return "(empty payload)"
    return if (flat.length > max) flat.substring(0, max - 1) + "…" else flat
}

data class TruncatedText(val text: String, val truncated: Boolean)

fun truncateUtf8(text: String, maxBytes: Int): TruncatedText {
    val bytes = text.toByteArray(Charsets.UTF_8)
    if (bytes.size <= maxBytes) return TruncatedText(text, false)
    var cut = maxBytes
    while (cut > 0 && (bytes[cut].toInt() and 0xc0) == 0x80) cut--
    return TruncatedText(String(bytes, 0, cut, Charsets.UTF_8), true)
}
