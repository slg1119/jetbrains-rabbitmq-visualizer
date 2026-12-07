package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.core.RpcError
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/** Port of the move and replay cases in ui/src/handlers/redrive.test.ts. */
class MoveReplayTest {
    private fun dead(i: Int) = FakeBroker.Msg(
        payload = if (i == 2) btoa("\u0000binary") else "{\"n\":$i}",
        payloadEncoding = if (i == 2) "base64" else "string",
        properties = obj("""{"delivery_mode":2,"content_type":"application/json","headers":{"x-death":[{"count":1,"queue":"src","reason":"rejected"}],"tenant":"acme"}}"""),
    )

    @Test fun `move messages shares the republish path and preserves properties`() = runTest {
        val queues = mutableMapOf("source" to mutableListOf(dead(0), dead(2)), "destination" to mutableListOf())
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.moveMessages", """{"vhost":"/","source":"source","destination":"destination","destinationVhost":"/other","count":2}""")
        assertEquals(obj("""{"moved":2,"failed":0,"returned":0,"method":"republish"}"""), result)
        assertEquals(0, queues["source"]!!.size)
        assertEquals(listOf(dead(0), dead(2)), queues["destination"])
        assertTrue(broker.calls.any { it.path == "/api/queues/%2Fother/destination" })
        assertTrue(broker.calls.any { it.path == "/api/exchanges/%2Fother/amq.default/publish" })
    }

    @Test fun `move uses the shovel between virtual hosts when available`() = runTest {
        val broker = FakeBroker(mutableMapOf("source" to mutableListOf(dead(0)), "destination" to mutableListOf()), shovels = true)
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.moveMessages", """{"vhost":"/","source":"source","destination":"destination","destinationVhost":"/other","count":"all"}""")
        assertEquals(JsonPrimitive("shovel"), result["method"])
        val value = broker.calls.first { it.method == "PUT" }.body!!["value"]!!.jsonObject
        assertEquals(JsonPrimitive("amqp:///%2F"), value["src-uri"])
        assertEquals(JsonPrimitive("amqp:///%2Fother"), value["dest-uri"])
        assertEquals(JsonPrimitive("queue-length"), value["src-delete-after"])
    }

    @Test fun `move refuses the same queue and a bad count`() = runTest {
        val worker = messageService(FakeBroker(mutableMapOf("source" to mutableListOf())), backgroundScope)
        assertEquals("invalid_params", worker.refusal("rmq.moveMessages", """{"vhost":"/","source":"source","destination":"source"}""").code)
        assertEquals("invalid_params", worker.refusal("rmq.moveMessages", """{"vhost":"/","source":"source","destination":"other","count":0}""").code)
    }

    @Test fun `replay sends messages sequentially, preserves saved metadata and reports progress`() = runTest {
        val queues = mutableMapOf("orders" to mutableListOf<FakeBroker.Msg>(), "email" to mutableListOf())
        val worker = messageService(FakeBroker(queues), backgroundScope)
        val messages = JsonArray((0 until 51).map { i -> buildJsonObject {
            put("payload", "$i"); put("payloadEncoding", "string")
            if (i == 2) { put("routingKey", "email"); putJsonObject("headers") { put("source", "shop") } }
        } })
        val input = buildJsonObject { put("vhost", "/"); put("exchange", ""); put("routingKey", "orders"); put("messages", messages); put("ratePerSecond", 500) }
        assertEquals(obj("""{"sent":51,"routed":51,"unrouted":0}"""), worker.registry.dispatch("rmq.replay", input).jsonObject)
        assertEquals("2", queues["email"]!![0].payload)
        assertEquals(obj("""{"source":"shop"}"""), queues["email"]!![0].properties["headers"])
        assertEquals((0 until 51).filter { it != 2 }.map { "$it" }, queues["orders"]!!.map { it.payload })
        assertTrue((worker.host as TestHost).emits.any { it.first == "rmq.replay.progress" })
    }

    @Test fun `replay stops on the first error and states the partial count`() = runTest {
        val queues = mutableMapOf("orders" to mutableListOf<FakeBroker.Msg>())
        val broker = FakeBroker(queues, failPublish = { _, n -> n == 2 })
        val worker = messageService(broker, backgroundScope)
        val e = runCatching { worker.request("rmq.replay", """{"vhost":"/","exchange":"","routingKey":"orders","messages":[{"payload":"0","payloadEncoding":"string"},{"payload":"1","payloadEncoding":"string"},{"payload":"2","payloadEncoding":"string"}]}""") }.exceptionOrNull()
        assertTrue(e?.message?.contains("Sent 1 of 3, then:") == true, "got ${e?.message}")
        assertEquals(1, queues["orders"]!!.size)
        assertEquals(2, broker.calls.count { it.path.endsWith("/publish") })
    }

    @Test fun `readOnly refuses move and replay before a broker mutation`() = runTest {
        val queues = mutableMapOf("source" to mutableListOf(dead(0)), "destination" to mutableListOf())
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope, readOnly = true)
        assertEquals("not_permitted", worker.refusal("rmq.moveMessages", """{"vhost":"/","source":"source","destination":"destination","count":1}""").code)
        assertEquals("not_permitted", worker.refusal("rmq.replay", """{"vhost":"/","exchange":"","routingKey":"destination","messages":[{"payload":"hello","payloadEncoding":"string"}]}""").code)
        assertEquals(1, queues["source"]!!.size)
        assertEquals(0, queues["destination"]!!.size)
        assertTrue(broker.calls.all { it.method == "GET" })
    }
}
