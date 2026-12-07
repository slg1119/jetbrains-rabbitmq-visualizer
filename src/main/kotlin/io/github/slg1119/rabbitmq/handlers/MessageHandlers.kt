package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.client.GetMessagesOptions
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.serialization.json.*

object MessageHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        service.registry.handle("rmq.peek") { raw ->
            val input = raw as? JsonObject ?: JsonObject(emptyMap())
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val count = clamp(input["count"], 1, MAX_PEEK, 1)
            if (input["requeue"] == JsonPrimitive(false)) throw failure("not_permitted", "Only requeued messages are supported.")
            service.mutate("Get messages") { connection ->
                peekAnswer(service.client.getMessages(connection.config, connection.password, vhost, queue, count, true), true)
            }
        }
        service.registry.handle("rmq.searchFetch") { raw ->
            val input = raw as? JsonObject ?: JsonObject(emptyMap())
            val vhost = text(input["vhost"], "vhost", true)
            val queue = text(input["queue"], "queue")
            val count = clamp(input["count"], 1, MAX_SEARCH_FETCH, 1)
            service.mutate("Fetch for search") { connection ->
                val opts = GetMessagesOptions(MAX_SEARCH_FETCH, maxOf(512, SEARCH_PAYLOAD_BUDGET / count))
                peekAnswer(service.client.getMessages(connection.config, connection.password, vhost, queue, count, true, opts), true)
            }
        }
    }
}

fun peekAnswer(messages: JsonArray, requeue: Boolean): JsonObject {
    val fitted = fitMessages(messages.map { toPeek(it as? JsonObject ?: JsonObject(emptyMap())) })
    val last = fitted.lastOrNull()?.get("remaining")?.jsonPrimitive?.longOrNull
    return buildJsonObject {
        put("messages", JsonArray(fitted))
        put("remaining", if (last == null) 0L else last + if (requeue) fitted.size else 0)
    }
}

fun toPeek(m: JsonObject): JsonObject {
    fun string(key: String) = (m[key] as? JsonPrimitive)?.takeIf { it.isString }?.content.orEmpty()
    fun number(key: String) = (m[key] as? JsonPrimitive)?.takeUnless { it.isString }?.longOrNull ?: 0
    return buildJsonObject {
        put("payload", string("payload"))
        put("encoding", if (string("payload_encoding") == "base64") "base64" else "string")
        put("bytes", number("payload_bytes"))
        put("redelivered", m["redelivered"] == JsonPrimitive(true))
        put("exchange", string("exchange"))
        put("routingKey", string("routing_key"))
        put("properties", m["properties"] as? JsonObject ?: JsonObject(emptyMap()))
        put("remaining", number("message_count"))
    }
}
