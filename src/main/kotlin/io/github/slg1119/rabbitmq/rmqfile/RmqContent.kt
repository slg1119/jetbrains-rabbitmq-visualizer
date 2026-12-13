package io.github.slg1119.rabbitmq.rmqfile

import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.MAX_PAYLOAD_BYTES
import io.github.slg1119.rabbitmq.domain.PROPERTY_KEYS
import io.github.slg1119.rabbitmq.domain.PeekMessage
import io.github.slg1119.rabbitmq.domain.parseStrictJson
import io.github.slg1119.rabbitmq.domain.utf8Bytes
import kotlinx.serialization.json.*
import java.nio.charset.CharacterCodingException
import java.util.Base64

private val prettyJson = Json { prettyPrint = true }

/** Produce one runnable request. Untrusted message data must never add requests, change options
 * (notably repeat and vhost), or cause environment variables to be expanded on replay. */
internal fun rmqContent(title: String, vhost: String, message: PeekMessage): String {
    fun invalid(reason: String): Nothing = throw failure("invalid_params", reason)
    fun line(value: String): String {
        if ('\n' in value || '\r' in value || value != value.trim()) invalid("Invalid .rmq field or header.")
        return value
    }
    if (message.payloadTruncated == true) invalid("The payload was trimmed")
    val exchange = message.exchange
    if (exchange.any { it.isWhitespace() } || exchange == "(default)" || exchange == "\"\"")
        invalid("The exchange cannot be represented in an .rmq file.")
    if (exchange.isEmpty() && message.routingKey.isEmpty()) invalid("The default exchange needs a routing key.")

    val decoded = if (message.encoding == "base64") {
        try {
            Base64.getDecoder().decode(message.payload).decodeToString(throwOnInvalidSequence = true)
        } catch (_: IllegalArgumentException) {
            invalid("Invalid base64 payload.")
        } catch (_: CharacterCodingException) {
            null
        }
    } else message.payload
    val body = if (decoded == null) message.payload else {
        val json = parseStrictJson(decoded)
        if (json is JsonObject || json is JsonArray) prettyJson.encodeToString(JsonElement.serializer(), json) else decoded
    }
    if (utf8Bytes(body) > MAX_PAYLOAD_BYTES) invalid("The .rmq publisher accepts payloads up to ${MAX_PAYLOAD_BYTES / 1024} KiB.")
    if (body.lineSequence().any { it.startsWith("###") }) invalid("The payload contains an .rmq request separator.")

    val headers = when (val h = message.properties["headers"]) {
        null, JsonNull -> emptyMap()
        is JsonObject -> h
        else -> invalid("Invalid message headers.")
    }
    val content = buildString {
        appendLine("### ${line(title)}")
        append("PUBLISH ${exchange.ifEmpty { "(default)" }}")
        if (message.routingKey.isNotEmpty()) append(" ${line(message.routingKey)}")
        appendLine()
        appendLine("vhost: ${line(vhost)}")
        for (key in PROPERTY_KEYS + "delivery_mode") {
            val value = message.properties[key]?.takeUnless { it == JsonNull } ?: continue
            if (value !is JsonPrimitive || value.booleanOrNull != null && !value.isString) invalid("Invalid $key.")
            appendLine("$key: ${line(value.content)}")
        }
        if (decoded == null) appendLine("content_encoding: base64")
        for ((key, value) in headers) {
            if (key.isBlank() || ':' in key || key.startsWith("#") || key.startsWith("//") ||
                key == "vhost" || key == "repeat" || key in RmqParser.propertyNames)
                invalid("The message contains a reserved or invalid .rmq header.")
            val text = if (value is JsonPrimitive) value.content else value.toString()
            appendLine("${line(key)}: ${line(text)}")
        }
        appendLine()
        append(body)
    }
    if (Regex("""\{\{[^{}]+}}""").containsMatchIn(content)) invalid("The message contains an .rmq variable.")
    try {
        RmqParser.parse(content).single().toPublish()
    } catch (e: RmqParseException) {
        invalid(e.message ?: "Invalid .rmq message.")
    }
    return content
}
