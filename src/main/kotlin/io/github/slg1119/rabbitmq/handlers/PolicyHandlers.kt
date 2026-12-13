package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.core.text
import io.github.slg1119.rabbitmq.domain.consoleObject
import io.github.slg1119.rabbitmq.domain.consoleString
import io.github.slg1119.rabbitmq.service.Connection
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.serialization.json.*
import java.util.regex.PatternSyntaxException

private fun invalidPolicy(message: String): Nothing = throw failure("invalid_params", message)

private fun policyTarget(input: JsonObject): Pair<String, String> {
    val vhost = text(input["vhost"], "Virtual host")
    val name = text(input["name"], "Name")
    if (vhost == "." || vhost == ".." || name == "." || name == "..")
        invalidPolicy("Virtual host and name cannot be . or ..")
    return vhost to name
}

private fun policyDefinition(value: JsonElement?): JsonObject {
    if (value !is JsonObject || value.isEmpty()) invalidPolicy("Definition must be a non-empty object.")
    for ((key, item) in value) {
        if (key.isBlank()) invalidPolicy("Definition keys must be non-empty.")
        val valid = when (item) {
            is JsonPrimitive -> item.isString || item.booleanOrNull != null || item.doubleOrNull?.isFinite() == true
            is JsonArray -> item.all { it is JsonPrimitive && it.isString }
            else -> false
        }
        if (!valid) invalidPolicy("Unsupported value for \"$key\" in Definition.")
    }
    return value
}

internal fun registerPolicyWrites(service: RabbitService) {
    suspend fun write(action: String, block: suspend (Connection) -> Unit) = service.mutate(action) { c ->
        requireCapability(c.provider, { it.admin }, "Policies")
        try {
            block(c)
        } catch (e: ApiError) {
            if (e.status != 401 && e.status != 403) throw e
            throw failure("not_permitted", "$action needs a RabbitMQ user with the policymaker or administrator tag.")
        }
        JsonObject(emptyMap())
    }

    service.registry.handle("rmq.putPolicy") { raw ->
        val input = consoleObject(raw)
        val (vhost, name) = policyTarget(input)
        val pattern = text(input["pattern"], "Pattern")
        try {
            Regex(pattern)
        } catch (_: PatternSyntaxException) {
            invalidPolicy("Pattern must be a valid regular expression.")
        }
        val applyTo = consoleString(input["applyTo"])
        if (applyTo !in setOf("queues", "exchanges", "all")) invalidPolicy("Apply to must be queues, exchanges or all.")
        val priority = input["priority"] as? JsonPrimitive
        if (priority == null || priority.isString || priority.doubleOrNull?.rem(1.0) != 0.0)
            invalidPolicy("Priority must be an integer.")
        val definition = policyDefinition(input["definition"])
        write("Save policy") { c ->
            service.client.putPolicy(c.config, c.password, vhost, name, pattern, applyTo, priority, definition)
        }
    }
    service.registry.handle("rmq.deletePolicy") { raw ->
        val (vhost, name) = policyTarget(consoleObject(raw))
        write("Delete policy") { c -> service.client.deletePolicy(c.config, c.password, vhost, name) }
    }
}
