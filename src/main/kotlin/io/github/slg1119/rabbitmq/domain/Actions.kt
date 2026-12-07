// Pure helpers and request types for the management actions (publish, get, purge, delete, declare, close).
// Port of ui/src/actions.ts: shared by the handlers; no HTTP, no IDE imports.
package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.math.BigDecimal
import java.util.Locale
import kotlin.math.abs
import kotlin.math.floor

/** One AMQP message as rmq.peek / rmq.searchFetch answer it (TS `PeekMessage`). */
@Serializable
data class PeekMessage(
    val payload: String,
    /** "string" or "base64". */
    val encoding: String,
    val bytes: Long,
    val redelivered: Boolean,
    val exchange: String,
    val routingKey: String,
    val properties: JsonObject,
    /** Messages the server reported left in the queue after this one was taken. */
    val remaining: Long,
    /** The payload shown is shorter than the message (`bytes` is the original size): trimmed to fit one answer. */
    val payloadTruncated: Boolean? = null,
)

@Serializable
data class PeekResult(val messages: List<PeekMessage>, val remaining: Long)

/** TS `PublishResult` (the client's own PublishResult is one publish's `routed`). */
@Serializable
data class PublishSummaryResult(val sent: Int, val routed: Int, val unrouted: Int)

/** Orca caps a request input at 64 KiB; leave room for the rest of the JSON. */
const val MAX_PAYLOAD_BYTES = 60 * 1024
const val MAX_REPEAT = 100
const val MAX_PEEK = 100

/** AMQP basic properties the publish form accepts, besides headers and delivery mode. */
val PROPERTY_KEYS = listOf("content_type", "correlation_id", "message_id", "reply_to", "expiration", "priority", "type", "app_id")

data class ParseResult<T>(val values: T, val errors: List<String>)

private val PLAIN_NUMBER = Regex("^-?(0|[1-9]\\d*)(\\.\\d+)?$")
private const val MAX_SAFE_INTEGER = 9007199254740991.0

/** `true`/`false` become booleans and plain decimal numbers become numbers; anything else stays text. */
fun typedValue(raw: String): JsonPrimitive {
    if (raw == "true") return JsonPrimitive(true)
    if (raw == "false") return JsonPrimitive(false)
    if (PLAIN_NUMBER.matches(raw)) {
        val n = raw.toDouble()
        if (n.isFinite() && abs(kotlin.math.truncate(n)) <= MAX_SAFE_INTEGER) return jsNumber(n)
    }
    return JsonPrimitive(raw)
}

/** A JS number as JSON: whole values without a fraction (3.0 → 3). */
internal fun jsNumber(n: Double): JsonPrimitive =
    if (n == floor(n) && abs(n) < 1e21) JsonPrimitive(BigDecimal(n).toBigInteger()) else JsonPrimitive(n)

/**
 * One `key=value` per line. Blank lines and lines starting with `#` are skipped; the first `=` splits,
 * so values may contain `=`. With `typed`, numbers and booleans are parsed.
 */
fun parseKeyValues(text: String, typed: Boolean = true): ParseResult<Map<String, JsonPrimitive>> {
    val values = linkedMapOf<String, JsonPrimitive>()
    val errors = mutableListOf<String>()
    text.split(Regex("\\r?\\n")).forEachIndexed { i, line ->
        val trimmed = line.trim()
        if (trimmed.isEmpty() || trimmed.startsWith("#")) return@forEachIndexed
        val at = trimmed.indexOf('=')
        val key = if (at < 0) "" else trimmed.substring(0, at).trim()
        if (key.isEmpty()) {
            errors.add("Line ${i + 1}: expected key=value")
            return@forEachIndexed
        }
        if (key in values) errors.add("Line ${i + 1}: duplicate key \"$key\"")
        val raw = trimmed.substring(at + 1).trim()
        values[key] = if (typed) typedValue(raw) else JsonPrimitive(raw)
    }
    return ParseResult(values, errors)
}

data class ParsedProperties(val contentType: String?, val properties: Map<String, JsonPrimitive>)

/** The properties box: known AMQP properties only; `priority` is a number 0–255. */
fun parseProperties(text: String): ParseResult<ParsedProperties> {
    val parsed = parseKeyValues(text, false)
    val errors = parsed.errors.toMutableList()
    val properties = linkedMapOf<String, JsonPrimitive>()
    var contentType: String? = null
    val digits = Regex("^\\d+$")
    for ((key, raw) in parsed.values) {
        val value = raw.content
        if (key !in PROPERTY_KEYS) {
            errors.add("Unknown property \"$key\" (use ${PROPERTY_KEYS.joinToString(", ")})")
        } else if (key == "content_type") {
            if (value.isNotEmpty()) contentType = value
        } else if (key == "priority") {
            if (!digits.matches(value) || value.toBigInteger() > 255.toBigInteger()) errors.add("priority must be a whole number 0–255")
            else properties["priority"] = JsonPrimitive(value.toInt())
        } else if (key == "expiration" && !digits.matches(value)) {
            errors.add("expiration must be milliseconds, such as 60000")
        } else if (value.isNotEmpty()) properties[key] = JsonPrimitive(value)
    }
    return ParseResult(ParsedProperties(contentType, properties), errors)
}

fun utf8Bytes(text: String): Int = text.toByteArray(Charsets.UTF_8).size

fun isJsonContentType(contentType: String?): Boolean =
    !contentType.isNullOrEmpty() && Regex("(^|[/+])json(\\s*;|$)", RegexOption.IGNORE_CASE).containsMatchIn(contentType.trim())

private val JSON_NUMBER = Regex("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?")

/** Strict JSON.parse: kotlinx accepts unquoted literals, so they are checked here. */
internal fun parseStrictJson(text: String): JsonElement? = runCatching {
    fun valid(value: JsonElement): Boolean = when (value) {
        is JsonObject -> value.values.all(::valid)
        is JsonArray -> value.all(::valid)
        is JsonPrimitive -> value.isString || value == JsonNull || value.content == "true" || value.content == "false" ||
            JSON_NUMBER.matches(value.content)
    }
    RmqJson.parseToJsonElement(text).takeIf(::valid)
}.getOrNull()

fun isValidJson(text: String): Boolean = parseStrictJson(text) != null

data class PrettyPayload(val code: String, val json: Boolean)

/** Pretty JSON when a string payload parses as JSON (objects and arrays only), else the payload as is. */
fun prettyPayload(payload: String, encoding: String): PrettyPayload {
    if (encoding == "string") {
        val trimmed = payload.trim()
        if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
            val parsed = parseStrictJson(trimmed)
            if (parsed != null) return PrettyPayload(jsonPretty(parsed), true)
        }
    }
    return PrettyPayload(payload, false)
}

/** `JSON.stringify(value, null, 2)`. */
internal fun jsonPretty(value: JsonElement, indent: String = ""): String = when (value) {
    is JsonObject -> if (value.isEmpty()) "{}" else value.entries.joinToString(",\n", "{\n", "\n$indent}") { (k, v) ->
        "$indent  ${JsonPrimitive(k)}: ${jsonPretty(v, "$indent  ")}"
    }
    is JsonArray -> if (value.isEmpty()) "[]" else value.joinToString(",\n", "[\n", "\n$indent]") { "$indent  ${jsonPretty(it, "$indent  ")}" }
    is JsonPrimitive -> if (value.isString || value == JsonNull || value.booleanOrNull != null) value.toString()
        else value.content.toDoubleOrNull()?.takeIf { it.isFinite() }?.let { d ->
            if (d == floor(d) && abs(d) < 1e21) BigDecimal(d).toBigInteger().toString()
            else d.toString().takeUnless { 'E' in it } ?: value.content
        } ?: value.content
}

/** A whole number in [min, max] from text, or null. */
fun wholeNumberIn(text: String, min: Int, max: Int): Int? {
    val t = text.trim()
    if (!Regex("^\\d+$").matches(t)) return null
    val n = t.toBigInteger()
    return if (n >= min.toBigInteger() && n <= max.toBigInteger()) n.toInt() else null
}

/** A JSON number floored and clamped to [min, max]; anything else is `fallback` (clamped too). */
fun clamp(value: JsonElement?, min: Int, max: Int, fallback: Int): Int {
    val number = (value as? JsonPrimitive)?.takeIf { !it.isString && it != JsonNull }?.doubleOrNull?.takeIf { it.isFinite() }
    val n = number?.let { floor(it) } ?: fallback.toDouble()
    return n.coerceIn(min.toDouble(), max.toDouble()).toInt()
}

data class ToneSummary(val tone: String, val text: String)

/** How the panel words a publish result. */
fun publishSummary(r: PublishSummaryResult): ToneSummary {
    if (r.sent == 1) {
        return if (r.unrouted != 0) ToneSummary("warning", "Message published, but not routed.") else ToneSummary("success", "Message published.")
    }
    if (r.unrouted == 0) return ToneSummary("success", "Published ${r.sent} messages.")
    return ToneSummary("warning", "Published ${r.sent} messages, but ${r.unrouted} not routed.")
}

data class PublishDraft(val headers: String, val properties: String, val payload: String, val encoding: String, val repeat: String)

data class PublishCheck(
    /** Problems that stop the publish. */
    val blockers: List<String>,
    /** Problems worth a look that do not stop it. */
    val warnings: List<String>,
    val headers: Map<String, JsonPrimitive>,
    val contentType: String?,
    val properties: Map<String, JsonPrimitive>,
    val repeat: Int?,
    val bytes: Int,
    val headersInvalid: Boolean,
    val propertiesInvalid: Boolean,
)

/** Validates the publish form: the panel shows blockers and warnings and sends only when there are no blockers. */
fun checkPublish(d: PublishDraft, exchange: String, routingKey: String): PublishCheck {
    val headers = parseKeyValues(d.headers)
    val props = parseProperties(d.properties)
    val repeat = wholeNumberIn(d.repeat, 1, MAX_REPEAT)
    val bytes = utf8Bytes(d.payload)
    val blockers = buildList {
        headers.errors.forEach { add("Headers: $it") }
        props.errors.forEach { add("Properties: $it") }
        if (repeat == null) add("Repeat must be a whole number 1–$MAX_REPEAT.")
        if (bytes > MAX_PAYLOAD_BYTES) add("Payload is ${String.format(Locale.ROOT, "%.1f", bytes / 1024.0)} KiB; the limit is ${MAX_PAYLOAD_BYTES / 1024} KiB.")
        if (d.encoding == "base64" && !Regex("^[A-Za-z0-9+/\\s]*={0,2}\\s*$").matches(d.payload)) add("Payload is not valid base64.")
        if (exchange.isEmpty() && routingKey.isEmpty()) add("The default exchange needs a routing key (a queue name).")
    }
    val warnings = if (d.encoding == "string" && isJsonContentType(props.values.contentType) && d.payload.isNotBlank() && !isValidJson(d.payload))
        listOf("content_type is JSON but the payload is not valid JSON; it will be sent as is.") else emptyList()
    return PublishCheck(
        blockers, warnings, headers.values, props.values.contentType, props.values.properties,
        repeat, bytes, headers.errors.isNotEmpty(), props.errors.isNotEmpty(),
    )
}
