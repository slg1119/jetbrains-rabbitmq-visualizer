package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*

internal fun consoleObject(v: JsonElement?) = v as? JsonObject ?: JsonObject(emptyMap())
internal fun consoleArray(v: JsonElement?) = v as? JsonArray ?: JsonArray(emptyList())
internal fun consoleString(v: JsonElement?) = (v as? JsonPrimitive)?.takeIf { it.isString }?.content.orEmpty()
internal fun consoleNumber(v: JsonElement?): JsonPrimitive =
    (v as? JsonPrimitive)?.takeIf { !it.isString && it.doubleOrNull?.isFinite() == true } ?: JsonPrimitive(0)
internal fun consoleBool(v: JsonElement?) = v == JsonPrimitive(true)

private fun JsonObject.str(key: String) = consoleString(this[key])
private fun JsonObject.num(key: String) = consoleNumber(this[key])
private fun JsonObject.obj(key: String) = consoleObject(this[key])
private fun JsonObject.rate(key: String) = obj("message_stats").obj("${key}_details").num("rate")
private fun JsonObjectBuilder.strings(r: JsonObject, vararg names: String) = names.forEach { put(it, r.str(it)) }
private fun JsonObjectBuilder.numbers(r: JsonObject, vararg names: Pair<String, String>) =
    names.forEach { (out, input) -> put(out, r.num(input)) }

fun connectionRow(r: JsonObject) = buildJsonObject {
    strings(r, "name", "user", "vhost", "state", "protocol")
    put("peer", listOf(r.str("peer_host"), r.num("peer_port").takeUnless { it.doubleOrNull == 0.0 }?.content.orEmpty()).filter { it.isNotEmpty() }.joinToString(":"))
    put("client", r.obj("client_properties").str("connection_name").ifEmpty { r.obj("client_properties").str("product") })
    numbers(r, "channels" to "channels", "connectedAt" to "connected_at")
    put("recvRate", r.obj("recv_oct_details").num("rate"))
    put("sendRate", r.obj("send_oct_details").num("rate"))
}
fun channelRow(r: JsonObject) = buildJsonObject {
    strings(r, "name", "user", "vhost", "state")
    put("connection", r.obj("connection_details").str("name"))
    numbers(r, "consumers" to "consumer_count", "prefetch" to "prefetch_count", "unacked" to "messages_unacknowledged")
    put("publishRate", r.rate("publish")); put("deliverRate", r.rate("deliver_get")); put("ackRate", r.rate("ack"))
}
fun exchangeRow(r: JsonObject) = buildJsonObject {
    strings(r, "name", "vhost", "type")
    put("durable", consoleBool(r["durable"])); put("autoDelete", consoleBool(r["auto_delete"])); put("internal", consoleBool(r["internal"]))
    put("inRate", r.rate("publish_in")); put("outRate", r.rate("publish_out")); put("arguments", r.obj("arguments"))
}
fun vhostRow(r: JsonObject) = buildJsonObject {
    strings(r, "name")
    numbers(r, "messages" to "messages", "ready" to "messages_ready", "unacked" to "messages_unacknowledged")
}
fun bindingRow(r: JsonObject) = buildJsonObject {
    strings(r, "source", "destination")
    put("propertiesKey", r.str("properties_key")); put("destinationType", r.str("destination_type")); put("routingKey", r.str("routing_key")); put("arguments", r.obj("arguments"))
}
fun consumerRow(r: JsonObject) = buildJsonObject {
    put("tag", r.str("consumer_tag")); put("channel", r.obj("channel_details").str("name"))
    put("ackRequired", consoleBool(r["ack_required"])); put("prefetch", r.num("prefetch_count"))
}
fun queueDetail(r: JsonObject, bindings: List<JsonElement>) = buildJsonObject {
    strings(r, "name", "vhost", "type", "state", "node", "policy")
    put("durable", consoleBool(r["durable"])); put("autoDelete", consoleBool(r["auto_delete"])); put("exclusive", consoleBool(r["exclusive"]))
    put("arguments", r.obj("arguments"))
    numbers(r, "messages" to "messages", "ready" to "messages_ready", "unacked" to "messages_unacknowledged", "consumers" to "consumers", "memory" to "memory")
    put("consumerList", JsonArray(consoleArray(r["consumer_details"]).map { consumerRow(consoleObject(it)) }))
    put("publishRate", r.rate("publish")); put("deliverRate", r.rate("deliver_get")); put("ackRate", r.rate("ack")); put("redeliverRate", r.rate("redeliver"))
    put("idleSince", r.str("idle_since")); put("bindings", JsonArray(bindings.map { bindingRow(consoleObject(it)) }))
}
fun exchangeDetail(r: JsonObject, bindings: List<JsonElement>) = buildJsonObject {
    exchangeRow(r).forEach { (key, value) -> put(key, value) }
    put("bindings", JsonArray(bindings.map { bindingRow(consoleObject(it)) }))
}
