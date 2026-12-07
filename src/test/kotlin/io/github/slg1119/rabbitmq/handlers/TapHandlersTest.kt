package io.github.slg1119.rabbitmq.handlers

// Port of ui/src/handlers/tap.test.ts: one JUnit test per TS case, same descriptions.

import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import io.github.slg1119.rabbitmq.client.HttpResponseSpec
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
class TapHandlersTest {
    data class Call(val method: String, val url: String, val body: JsonElement?)

    /** A fake Management API: one topic exchange, tap queues that hold two orders.created messages. */
    private class Broker : HttpTransport {
        val calls = mutableListOf<Call>()
        private val tapQueues = mutableSetOf<String>()
        private val tap = Regex("/api/queues/%2F/(orca\\.tap\\.[0-9a-f]+)(/get)?$")
        override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
            val url = request.url
            val method = request.method
            calls.add(Call(method, url, request.body?.let { RmqJson.parseToJsonElement(it) }))
            val m = tap.find(url.substringBefore('?'))
            if (m != null && method == "PUT") { tapQueues.add(m.groupValues[1]); return HttpResponseSpec(201, "") }
            if (m != null && method == "DELETE") return if (tapQueues.remove(m.groupValues[1])) HttpResponseSpec(204, "") else HttpResponseSpec(404, """{"reason":"Not Found"}""")
            if (m != null && m.groupValues[2].isNotEmpty()) {
                if (m.groupValues[1] !in tapQueues) return HttpResponseSpec(404, """{"reason":"Not Found"}""")
                return HttpResponseSpec(200, JsonArray(listOf(1, 2).map { i ->
                    buildJsonObject {
                        put("payload", """{"orderId":"ord_$i"}"""); put("payload_encoding", "string"); put("payload_bytes", 18); put("redelivered", false)
                        put("exchange", "shop.events"); put("routing_key", "order.created"); put("message_count", 2 - i); putJsonObject("properties") { put("content_type", "application/json") }
                    }
                }).toString())
            }
            if (url.contains("/api/bindings/")) return HttpResponseSpec(201, "")
            if (url.endsWith("/api/exchanges/%2F/shop.events")) return HttpResponseSpec(200, """{"name":"shop.events","type":"topic"}""")
            return HttpResponseSpec(200, if (url.contains("/api/overview")) "{}" else "[]")
        }
    }

    private fun tapCalls(calls: List<Call>) = calls.filter { it.url.contains("orca.tap.") || it.url.contains("/api/bindings/") }
    private fun ask(vararg pairs: Pair<String, Any>) = JsonObject(pairs.associate { (k, v) -> k to if (v is Number) JsonPrimitive(v) else JsonPrimitive(v.toString()) })

    private suspend fun rejects(code: String, message: Regex? = null, block: suspend () -> Any?) {
        val e = runCatching { block() }.exceptionOrNull()
        assertTrue(e is RpcError && e.code == code && (message == null || message.containsMatchIn(e.message ?: "")), "expected $code ${message ?: ""}, got $e")
    }

    @Test fun `rmq tap start is refused with not_permitted in readOnly, before any broker write`() = runTest {
        val broker = Broker()
        val host = TestHost().apply { settings.set("readOnly", JsonPrimitive(true)) }
        val service = RabbitService(host, broker, backgroundScope)
        TapHandlers.register(service)
        rejects("not_permitted", Regex("readOnly")) { service.registry.dispatch("rmq.tap.start", ask("vhost" to "/", "exchange" to "shop.events")) }
        assertEquals(emptyList<Call>(), tapCalls(broker.calls))
        rejects("invalid_params") { service.registry.dispatch("rmq.tap.start", ask("vhost" to "/")) }
    }

    @Test fun `start, poll, list and stop go through the worker, deactivate deletes running taps`() = runTest {
        val broker = Broker()
        val service = RabbitService(TestHost(), broker, backgroundScope)
        TapHandlers.register(service)
        val started = service.registry.dispatch("rmq.tap.start", ask("vhost" to "/", "exchange" to "shop.events", "routingKey" to "order.*")).jsonObject
        val queue = started.getValue("queue").jsonPrimitive.content
        val tapId = started.getValue("tapId").jsonPrimitive.content
        assertTrue(Regex("^orca\\.tap\\.[0-9a-f]{8}$").matches(queue), queue)
        assertEquals(JsonPrimitive(1), started["bindings"])
        val declare = broker.calls.first { it.method == "PUT" && it.url.contains(queue) }
        assertEquals(RmqJson.parseToJsonElement("""{ "durable": false, "auto_delete": false, "arguments": { "x-expires": 60000, "x-max-length": 1000, "x-overflow": "drop-head", "x-queue-type": "classic", "x-orca-tap": true } }"""), declare.body)
        val bind = broker.calls.first { it.url.contains("/api/bindings/") }
        assertTrue(bind.url.endsWith("/api/bindings/%2F/e/shop.events/q/$queue"), bind.url)
        assertEquals(RmqJson.parseToJsonElement("""{ "routing_key": "order.*", "arguments": {} }"""), bind.body)

        val polled = service.registry.dispatch("rmq.tap.poll", ask("tapId" to tapId, "max" to 10)).jsonObject
        assertEquals(JsonPrimitive(true), polled["active"])
        assertEquals(
            listOf(listOf("1", "order.created", "ord_1"), listOf("2", "order.created", "ord_2")),
            polled.getValue("messages").jsonArray.map { m ->
                val o = m.jsonObject
                listOf(o.getValue("seq").jsonPrimitive.content, o.getValue("routingKey").jsonPrimitive.content, RmqJson.parseToJsonElement(o.getValue("payload").jsonPrimitive.content).jsonObject.getValue("orderId").jsonPrimitive.content)
            }
        )
        val get = broker.calls.first { it.url.endsWith("$queue/get") }
        assertEquals(JsonPrimitive("ack_requeue_false"), get.body!!.jsonObject["ackmode"])
        assertEquals(JsonPrimitive(10), get.body!!.jsonObject["count"])

        val listed = service.registry.dispatch("rmq.tap.list", null).jsonObject
        assertEquals(
            listOf(listOf("shop.events", queue, "order.*")),
            listed.getValue("taps").jsonArray.map { t -> listOf("exchange", "queue", "routingKey").map { t.jsonObject.getValue(it).jsonPrimitive.content } }
        )
        assertEquals(RmqJson.parseToJsonElement("""{ "ok": true }"""), service.registry.dispatch("rmq.tap.stop", ask("tapId" to tapId)))
        assertTrue(broker.calls.any { it.method == "DELETE" && it.url.endsWith(queue) })
        rejects("not_found", Regex("not running")) { service.registry.dispatch("rmq.tap.poll", ask("tapId" to tapId)) }

        val second = service.registry.dispatch("rmq.tap.start", ask("vhost" to "/", "exchange" to "shop.events")).jsonObject
        val secondQueue = second.getValue("queue").jsonPrimitive.content
        service.stop()
        runCurrent()
        assertTrue(broker.calls.any { it.method == "DELETE" && it.url.endsWith(secondQueue) }, "deactivate deletes the tap queue")
        assertEquals(0, service.tapEngine.size())
    }
}
