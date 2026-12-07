package io.github.slg1119.rabbitmq.core

import kotlinx.serialization.json.JsonElement

typealias Handler = suspend (input: JsonElement?) -> JsonElement
class RequestRegistry {
    private val handlers = linkedMapOf<String, Handler>()
    fun handle(name: String, handler: Handler) {
        check(name !in handlers) { "Duplicate request $name" }
        handlers[name] = handler
    }
    suspend fun dispatch(name: String, input: JsonElement?): JsonElement =
        (handlers[name] ?: throw failure("not_found", "Unknown request $name"))(input)
    fun names(): Set<String> = handlers.keys.toSet()
}
