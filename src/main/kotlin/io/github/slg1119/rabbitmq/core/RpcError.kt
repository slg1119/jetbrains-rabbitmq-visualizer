package io.github.slg1119.rabbitmq.core

import io.github.slg1119.rabbitmq.client.ApiError
import kotlinx.serialization.json.*

class RpcError(val code: String, message: String) : Exception(message)
fun failure(code: String, message: String): RpcError = RpcError(code, message)
fun text(value: JsonElement?, field: String, allowEmpty: Boolean = false): String {
    val str = (value as? JsonPrimitive)?.takeIf { it.isString }?.content
    if (str == null || (!allowEmpty && str.isBlank()))
        throw failure("invalid_params", "$field must be a${if (allowEmpty) "" else " non-empty"} string.")
    return str
}
fun record(value: JsonElement?, field: String, valid: (JsonElement) -> Boolean): JsonObject? {
    if (value == null || value == JsonNull) return null
    val obj = value as? JsonObject ?: throw failure("invalid_params", "$field must be an object.")
    obj.forEach { (key, v) -> if (!valid(v)) throw failure("invalid_params", "$field.$key has an unsupported value.") }
    return obj
}
fun mapError(action: String, error: Throwable): RpcError {
    if (error is ApiError) {
        val code = when (error.status) {
            400, 404 -> "invalid_params"
            401, 403 -> "not_permitted"
            else -> "action_failed"
        }
        val hint = when (error.status) {
            404 -> "not found (it may have been deleted, or the vhost is wrong)"
            403 -> "permission denied for this user"
            401 -> "authentication failed"
            400 -> "rejected by RabbitMQ"
            null -> "RabbitMQ is unreachable"
            else -> "RabbitMQ returned an error"
        }
        return failure(code, "$action failed: $hint. ${error.message}")
    }
    if (error is RpcError && error.code in setOf("invalid_params", "not_permitted", "action_failed")) return error
    return failure("action_failed", "$action failed: ${error.message}")
}
