package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.client.MAX_STREAM_OFFSET
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.*
import java.util.Date

object StreamHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        service.registry.handle("rmq.streamBrowse") { raw ->
            val input = raw as? JsonObject ?: JsonObject(emptyMap())
            fun string(key: String) = (input[key] as? JsonPrimitive)?.takeIf { it.isString }?.content
            val vhost = string("vhost")
            val queue = string("queue")
            if (vhost == null || queue.isNullOrBlank()) throw failure("invalid_params", "vhost and queue are required.")
            val el = input["offset"]
            val offset: Any = when {
                el is JsonPrimitive && el.isString && el.content in setOf("first","last","next") -> el.content
                el is JsonObject -> safeNumber(el["timestamp"])?.let { Date(it * 1000) }
                else -> safeNumber(el)
            } ?: throw failure("invalid_params", "offset must be first, last, next, a nonnegative integer or an AMQP timestamp.")
            val count = if (input["count"] == null || input["count"] == JsonNull) 50 else safeNumber(input["count"])?.takeIf { it in 1..200 }?.toInt()
                ?: throw failure("invalid_params", "count must be a whole number 1–200.")
            val c = service.connection()
            requireCapability(c.provider, { it.stream }, "Streams")
            val info = try { service.client.getQueue(c.config, c.password, vhost, queue) as? JsonObject }
            catch (e: CancellationException) { throw e }
            catch (_: Exception) { throw failure("action_failed", "Could not look up queue type through the Management API.") }
            if (info?.get("type") != JsonPrimitive("stream")) throw failure("invalid_params", "Stream browsing is only supported for stream queues.")
            val result = service.streamBrowser.browse(c.config, c.password, vhost, queue, offset, count)
            val fitted = fitMessages(result.messages.map { it.message })
            buildJsonObject {
                put("messages", JsonArray(fitted.mapIndexed { index, message ->
                    JsonObject(RmqJson.encodeToJsonElement(PeekMessage.serializer(), message).jsonObject +
                        ("offset" to (result.messages[index].offset?.let(::JsonPrimitive) ?: JsonNull)))
                }))
                put("nextOffset", result.nextOffset?.let(::JsonPrimitive) ?: JsonNull)
            }
        }
    }

    private fun safeNumber(value: JsonElement?): Long? = (value as? JsonPrimitive)?.takeIf { !it.isString }
        ?.doubleOrNull?.takeIf { it.isFinite() && it >= 0 && it <= MAX_STREAM_OFFSET && it % 1.0 == 0.0 }?.toLong()
}
