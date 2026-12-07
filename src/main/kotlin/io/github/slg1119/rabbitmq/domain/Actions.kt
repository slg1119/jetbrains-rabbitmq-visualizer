package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.json.*
import kotlin.math.floor

const val MAX_PAYLOAD_BYTES = 60 * 1024
const val MAX_REPEAT = 100
const val MAX_PEEK = 100
val PROPERTY_KEYS = listOf("content_type", "correlation_id", "message_id", "reply_to", "expiration", "priority", "type", "app_id")

fun utf8Bytes(text: String): Int = text.toByteArray(Charsets.UTF_8).size
fun wholeNumberIn(text: String, min: Int, max: Int): Int? =
    text.trim().takeIf { it.matches(Regex("[0-9]+")) }?.toIntOrNull()?.takeIf { it in min..max }
fun clamp(value: JsonElement?, min: Int, max: Int, fallback: Int): Int {
    val number = (value as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
    return (number?.takeIf { it.isFinite() }?.let { floor(it).coerceIn(min.toDouble(), max.toDouble()).toInt() }
        ?: fallback.coerceIn(min, max))
}
fun isJsonContentType(contentType: String?): Boolean =
    contentType != null && Regex("(^|[/+])json(\\s*;|$)", RegexOption.IGNORE_CASE).containsMatchIn(contentType.trim())

fun isValidJson(text: String): Boolean = runCatching {
    fun valid(value: JsonElement): Boolean = when (value) {
        is JsonObject -> value.values.all(::valid)
        is JsonArray -> value.all(::valid)
        is JsonPrimitive -> value.isString || value == JsonNull || value.booleanOrNull != null ||
            value.content.matches(Regex("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?"))
    }
    valid(RmqJson.parseToJsonElement(text))
}.getOrDefault(false)

data class PrettyPayload(val code: String, val json: Boolean)
fun prettyPayload(payload: String, encoding: String): PrettyPayload {
    val trimmed = payload.trim()
    if (encoding == "string" && (trimmed.startsWith("{") || trimmed.startsWith("[")) && isValidJson(trimmed)) {
        val json = Json(RmqJson) { prettyPrint = true; prettyPrintIndent = "  " }
        return PrettyPayload(json.encodeToString(JsonElement.serializer(), RmqJson.parseToJsonElement(trimmed)), true)
    }
    return PrettyPayload(payload, false)
}
