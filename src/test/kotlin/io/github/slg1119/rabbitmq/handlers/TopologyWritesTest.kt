package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.RpcError
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.net.URI

class TopologyWritesTest {
    private val exchange = """{"vhost":"/","name":"my exchange","type":"topic"}"""
    private val binding = """{"vhost":"/","source":"my exchange","destination":"my queue","destinationType":"queue","routingKey":"","propertiesKey":"a /~"}"""

    @Test fun `writes use encoded paths and management bodies`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = messageService(transport, backgroundScope)
        suspend fun check(method: String, input: String, verb: String, path: String, body: String? = null) {
            transport.routes["$verb $path"] = HttpResponseSpec(204, "")
            assertEquals(obj("""{"ok":true}"""), service.request(method, input))
            val request = transport.requests.last()
            val uri = URI.create(request.url)
            assertEquals(verb, request.method)
            assertEquals(path, uri.rawPath + (uri.rawQuery?.let { "?$it" } ?: ""))
            assertEquals(body?.let(::obj), request.body?.let(::obj))
        }
        check("rmq.declareExchange", exchange, "PUT", "/api/exchanges/%2F/my%20exchange",
            """{"type":"topic","durable":true,"auto_delete":false,"internal":false,"arguments":{}}""")
        check("rmq.declareExchange", exchange.dropLast(1) + ""","durable":false,"autoDelete":true,"internal":true}""",
            "PUT", "/api/exchanges/%2F/my%20exchange",
            """{"type":"topic","durable":false,"auto_delete":true,"internal":true,"arguments":{}}""")
        check("rmq.deleteExchange", exchange, "DELETE", "/api/exchanges/%2F/my%20exchange")
        check("rmq.deleteExchange", exchange.dropLast(1) + ""","ifUnused":true}""",
            "DELETE", "/api/exchanges/%2F/my%20exchange?if-unused=true")
        for ((type, segment) in listOf("queue" to "q", "exchange" to "e")) {
            val input = binding.replace(""""destinationType":"queue"""", """"destinationType":"$type"""")
            val path = "/api/bindings/%2F/e/my%20exchange/$segment/my%20queue"
            check("rmq.bind", input, "POST", path, """{"routing_key":"","arguments":{}}""")
            check("rmq.bind", input.dropLast(1) + ""","arguments":{"a":"b","n":2,"flag":true}}""",
                "POST", path, """{"routing_key":"","arguments":{"a":"b","n":2,"flag":true}}""")
            check("rmq.unbind", input, "DELETE", "$path/a%20%2F~")
        }
    }

    @Test fun `invalid parameters never reach transport`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = messageService(transport, backgroundScope)
        suspend fun invalid(method: String, input: String, field: String, value: JsonElement?) {
            val params = obj(input).toMutableMap()
            if (value == null) params.remove(field) else params[field] = value
            val error = runCatching { service.registry.dispatch(method, JsonObject(params)) }.exceptionOrNull() as RpcError
            assertEquals("invalid_params", error.code, "$method $field $value")
        }
        for ((method, input, fields) in listOf(
            Triple("rmq.declareExchange", exchange, listOf("vhost", "name", "type")),
            Triple("rmq.deleteExchange", exchange, listOf("vhost", "name")),
            Triple("rmq.bind", binding, listOf("vhost", "source", "destination", "destinationType")),
            Triple("rmq.unbind", binding, listOf("vhost", "source", "destination", "destinationType", "propertiesKey"))
        )) {
            for (field in fields) for (value in listOf(null, JsonNull, JsonPrimitive(""), JsonPrimitive(7)))
                invalid(method, input, field, value)
        }
        for (method in listOf("rmq.declareExchange", "rmq.deleteExchange")) {
            for (name in listOf("amq.default", "amq.private", "x".repeat(256), "한".repeat(86)))
                invalid(method, exchange, "name", JsonPrimitive(name))
        }
        invalid("rmq.declareExchange", exchange, "type", JsonPrimitive("custom"))
        for (method in listOf("rmq.bind", "rmq.unbind")) {
            invalid(method, binding, "source", JsonPrimitive("amq.default"))
            invalid(method, binding, "destinationType", JsonPrimitive("other"))
        }
        for (value in listOf(null, JsonNull, JsonPrimitive(42))) invalid("rmq.bind", binding, "routingKey", value)
        for (value in listOf(JsonNull, JsonArray(emptyList()), obj("""{"x":null}"""), obj("""{"x":{}}""")))
            invalid("rmq.bind", binding, "arguments", value)
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `management failures map through mutate`() = runTest {
        val transport = FakeTransport(mapOf(
            "PUT /api/exchanges/*" to HttpResponseSpec(400, "{}"),
            "DELETE /api/exchanges/*" to HttpResponseSpec(403, "{}"),
            "POST /api/bindings/*" to HttpResponseSpec(500, "{}")
        ))
        val service = messageService(transport, backgroundScope)
        assertEquals("invalid_params", service.refusal("rmq.declareExchange", exchange).code)
        assertEquals("not_permitted", service.refusal("rmq.deleteExchange", exchange).code)
        assertEquals("action_failed", service.refusal("rmq.bind", binding).code)
        assertEquals("invalid_params", service.refusal("rmq.unbind", binding).code)
    }

    @Test fun `allows all exchange types at the UTF8 byte limit`() = runTest {
        val transport = FakeTransport(mapOf("PUT /api/exchanges/*" to HttpResponseSpec(204, "")))
        val service = messageService(transport, backgroundScope)
        for (type in listOf("direct", "fanout", "topic", "headers")) {
            val params = buildJsonObject { put("vhost", "/"); put("name", "한".repeat(85)); put("type", type) }
            assertEquals(obj("""{"ok":true}"""), service.registry.dispatch("rmq.declareExchange", params))
        }
    }
}
