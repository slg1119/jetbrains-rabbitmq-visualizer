package io.github.slg1119.rabbitmq.rmqfile

import io.github.slg1119.rabbitmq.domain.MAX_REPEAT
import io.github.slg1119.rabbitmq.domain.PROPERTY_KEYS
import io.github.slg1119.rabbitmq.domain.typedValue
import kotlinx.serialization.json.*

/** Pure conversion to the existing panel request representation; no I/O. */
fun RmqRequest.toPublish(profileVhost: String = "/"): JsonObject {
    if (repeat !in 1..MAX_REPEAT) throw RmqParseException(line, "Repeat must be 1–$MAX_REPEAT.")
    val fields = buildJsonObject {
        for ((name, value) in properties) {
            when (name) {
                "content_type", "content_encoding", "delivery_mode" -> Unit
                "priority" -> {
                    val priority = value.toIntOrNull()?.takeIf { it in 0..255 }
                        ?: throw RmqParseException(line, "priority must be 0–255.")
                    put(name, priority)
                }
                in PROPERTY_KEYS -> put(name, value)
                else -> throw RmqParseException(line, "$name is not supported yet.")
            }
        }
    }
    val persistent = when (properties["delivery_mode"]) {
        null, "2" -> true
        "1" -> false
        else -> throw RmqParseException(line, "delivery_mode must be 1 or 2.")
    }
    return buildJsonObject {
        put("vhost", vhost ?: profileVhost.ifEmpty { "/" })
        put("exchange", exchange)
        put("routingKey", routingKey)
        put("payload", body)
        put("payloadEncoding", properties["content_encoding"] ?: "string")
        put("repeat", repeat)
        put("persistent", persistent)
        properties["content_type"]?.let { put("contentType", it) }
        put("properties", fields)
        put("headers", JsonObject(headers.mapValues { typedValue(it.value) }))
    }
}
