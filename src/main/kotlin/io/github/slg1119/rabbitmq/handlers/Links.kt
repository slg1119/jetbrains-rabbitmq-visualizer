package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.core.mapError
import io.github.slg1119.rabbitmq.core.text
import io.github.slg1119.rabbitmq.domain.consoleObject
import io.github.slg1119.rabbitmq.domain.consoleString
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.serialization.json.*
import java.net.URI

// Status diagnostics can echo the upstream URI or credentials, even in HTTP error messages.
private val linkUri = Regex("""\b(?:amqps?|https?)://\S+""", RegexOption.IGNORE_CASE)
private val linkCredential = Regex("""\b(?:password|passwd|secret|token|authorization)["']?\s*[:=].*""", RegexOption.IGNORE_CASE)
private fun scrub(value: String) = value.replace(linkUri, "[redacted]").replace(linkCredential, "[redacted]")
private fun JsonObject.linkText(key: String) = scrub(consoleString(this[key]))

private fun hostname(value: JsonElement?): String? = try {
    URI.create(consoleString(value)).takeIf { it.isAbsolute }?.host
} catch (_: IllegalArgumentException) {
    null
}

private fun endpoint(row: JsonObject, side: String): String {
    val queue = row.linkText("${side}_queue")
    val exchange = row["${side}_exchange"]
    val key = row.linkText("${side}_exchange_key")
    val uri = row["${side}_uri"]
    val hosts = (if (uri is JsonArray) uri else listOf(uri)).mapNotNull(::hostname).joinToString(", ")
    val resource = when {
        queue.isNotEmpty() -> "queue $queue"
        exchange is JsonPrimitive && exchange.isString ->
            "exchange " + scrub(exchange.content).ifEmpty { "(default)" } + if (key.isEmpty()) "" else " ($key)"
        else -> ""
    }
    return listOf(resource, hosts).filter { it.isNotEmpty() }.joinToString(" @ ")
}

private fun JsonObjectBuilder.optional(key: String, value: String?) {
    if (!value.isNullOrEmpty()) put(key, value)
}

private fun shovelRow(row: JsonObject) = buildJsonObject {
    val state = row.linkText("state").ifEmpty { "unknown" }
    put("name", row.linkText("name"))
    put("vhost", row.linkText("vhost"))
    put("type", if (row["type"] == JsonPrimitive("static")) "static" else "dynamic")
    put("state", state)
    optional("node", row.linkText("node"))
    optional("timestamp", row.linkText("timestamp"))
    optional("source", endpoint(row, "src"))
    optional("destination", endpoint(row, "dest"))
    if (state == "terminated" || state == "error")
        optional("reason", row.linkText("reason").ifEmpty { row.linkText("error") })
}

private fun federationRow(row: JsonObject) = buildJsonObject {
    val type = if (row["type"] == JsonPrimitive("queue")) "queue" else "exchange"
    put("upstream", row.linkText("upstream"))
    put("vhost", row.linkText("vhost"))
    put("type", type)
    put("target", row.linkText(type))
    put("status", row.linkText("status").ifEmpty { "unknown" })
    optional("node", row.linkText("node"))
    optional("uri", hostname(row["uri"]))
    optional("error", row.linkText("error"))
    optional("timestamp", row.linkText("timestamp"))
}

private suspend fun linkStatus(mapRow: (JsonObject) -> JsonObject, request: suspend () -> JsonArray): JsonObject {
    val rows = try {
        request()
    } catch (e: ApiError) {
        if (e.status != 404) throw mapError("Shovels and federation", ApiError(scrub(e.message.orEmpty()), e.status))
        null
    }
    return buildJsonObject {
        put("available", rows != null)
        put("rows", JsonArray(rows.orEmpty().map { mapRow(consoleObject(it)) }))
    }
}

internal suspend fun readLinks(service: RabbitService, input: JsonElement?): JsonObject {
    val asked = consoleObject(input)["vhost"]?.let { text(it, "vhost", allowEmpty = true) }
    val (config, password, _, provider) = service.connection()
    requireCapability(provider, { it.cluster }, "Shovels and federation")
    val vhost = asked.orEmpty().ifEmpty { config.vhost }
    return coroutineScope {
        val shovels = async { linkStatus(::shovelRow) { service.client.listShovelStatus(config, password, vhost) } }
        val federation = async { linkStatus(::federationRow) { service.client.listFederationLinks(config, password, vhost) } }
        buildJsonObject {
            put("shovels", shovels.await())
            put("federation", federation.await())
        }
    }
}
