package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.client.FakeTransport
import io.github.slg1119.rabbitmq.client.HttpResponseSpec
import io.github.slg1119.rabbitmq.core.RpcError
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/** The publish/peek/purge/deleteQueue/declareQueue/closeConnection handlers of ui/src/worker.ts. */
class MessageHandlersTest {
    private val mutations = listOf(
        "rmq.publish" to """{"vhost":"/","exchange":"","routingKey":"jobs","payload":"x"}""",
        "rmq.peek" to """{"vhost":"/","queue":"jobs","count":1,"requeue":true}""",
        "rmq.purge" to """{"vhost":"/","queue":"jobs"}""",
        "rmq.deleteQueue" to """{"vhost":"/","queue":"jobs"}""",
        "rmq.declareQueue" to """{"vhost":"/","name":"jobs","durable":true,"autoDelete":false}""",
        "rmq.declareExchange" to """{"vhost":"/","name":"events","type":"topic"}""",
        "rmq.deleteExchange" to """{"vhost":"/","name":"events"}""",
        "rmq.bind" to """{"vhost":"/","source":"events","destination":"jobs","destinationType":"queue","routingKey":""}""",
        "rmq.unbind" to """{"vhost":"/","source":"events","destination":"jobs","destinationType":"queue","propertiesKey":"~"}""",
        "rmq.closeConnection" to """{"name":"conn-1"}""",
        "rmq.redrive" to """{"vhost":"/","from":"jobs.dlq","to":"jobs","count":"all","stripXDeath":true}""",
        "rmq.searchFetch" to """{"vhost":"/","queue":"jobs","count":10}""",
    )

    @Test fun `readOnly refuses every mutation and sends nothing`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = messageService(transport, backgroundScope, readOnly = true)
        for ((name, input) in mutations) {
            val error = service.refusal(name, input)
            assertEquals("not_permitted", error.code, name)
            assertTrue(error.message!!.endsWith("is disabled: the RabbitMQ Visualizer readOnly setting is on."), error.message)
        }
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `redrive targets stay available in readOnly mode`() = runTest {
        val broker = FakeBroker(mutableMapOf("jobs.dlq" to mutableListOf(), "jobs" to mutableListOf()))
        val service = messageService(broker, backgroundScope, readOnly = true)
        assertEquals(JsonPrimitive("jobs"), service.request("rmq.redriveTargets", """{"vhost":"/","queue":"jobs.dlq"}""")["suggested"])
    }

    @Test fun `publish sends repeat copies and counts unrouted ones`() = runTest {
        val broker = FakeBroker(mutableMapOf("jobs" to mutableListOf()))
        val service = messageService(broker, backgroundScope)
        val sent = service.request("rmq.publish", """{"vhost":"/","exchange":"","routingKey":"jobs","payload":"{\"n\":1}","contentType":"application/json","headers":{"tenant":"acme","attempt":2,"urgent":true},"properties":{"priority":5,"correlation_id":"c-1"},"repeat":3}""")
        assertEquals(obj("""{"sent":3,"routed":3,"unrouted":0}"""), sent)
        assertEquals(3, broker.queues["jobs"]!!.size)
        val body = broker.calls.first { it.path == "/api/exchanges/%2F/amq.default/publish" }.body!!
        assertEquals(obj("""{"priority":5,"correlation_id":"c-1","delivery_mode":2,"content_type":"application/json","headers":{"tenant":"acme","attempt":2,"urgent":true}}"""), body["properties"])
        assertEquals(JsonPrimitive("jobs"), body["routing_key"])
        assertEquals(JsonPrimitive("string"), body["payload_encoding"])
        val unrouted = service.request("rmq.publish", """{"vhost":"/","exchange":"events","routingKey":"nowhere","payload":"x","persistent":false,"repeat":2}""")
        assertEquals(obj("""{"sent":2,"routed":0,"unrouted":2}"""), unrouted)
        val last = broker.calls.last()
        assertEquals("/api/exchanges/%2F/events/publish", last.path)
        assertEquals(obj("""{"delivery_mode":1}"""), last.body!!["properties"])
    }

    @Test fun `publish repeat partial failure says how many were sent`() = runTest {
        val broker = FakeBroker(mutableMapOf("jobs" to mutableListOf()), failPublish = { _, n -> n == 3 })
        val service = messageService(broker, backgroundScope)
        val error = service.refusal("rmq.publish", """{"vhost":"/","routingKey":"jobs","payload":"x","repeat":5}""")
        assertEquals("action_failed", error.code)
        assertTrue(error.message!!.startsWith("Sent 2 of 5 messages, then: Publish failed: RabbitMQ returned an error. "), error.message)
        assertTrue(error.message!!.contains("500"))
        assertEquals(2, broker.queues["jobs"]!!.size)
    }

    @Test fun `a publish that fails at once is mapped like any action`() = runTest {
        val service = messageService(FakeTransport(emptyMap()), backgroundScope)
        val error = service.refusal("rmq.publish", """{"vhost":"/","routingKey":"jobs","payload":"x","repeat":4}""")
        assertEquals("invalid_params", error.code)
        assertTrue(error.message!!.startsWith("Publish 4 messages failed: not found (it may have been deleted, or the vhost is wrong). "), error.message)
    }

    @Test fun `publish to the default exchange without a routing key is invalid_params`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = messageService(transport, backgroundScope)
        val error = service.refusal("rmq.publish", """{"vhost":"/","exchange":"","routingKey":"","payload":"x"}""")
        assertEquals("invalid_params", error.code)
        assertEquals("Give a routing key (the queue name) for the default exchange.", error.message)
        assertEquals("invalid_params", service.refusal("rmq.publish", """{"vhost":"/","payload":"x"}""").code)
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `publish payload over the limit is invalid_params`() = runTest {
        val broker = FakeBroker(mutableMapOf("jobs" to mutableListOf()))
        val service = messageService(broker, backgroundScope)
        val over = buildJsonObject { put("vhost", "/"); put("routingKey", "jobs"); put("payload", "한".repeat(20 * 1024 + 1)) }
        val error = runCatching { service.registry.dispatch("rmq.publish", over) }.exceptionOrNull() as RpcError
        assertEquals("invalid_params", error.code)
        assertEquals("Payload is over 60 KiB.", error.message)
        assertTrue(broker.calls.isEmpty())
        val atLimit = buildJsonObject { put("vhost", "/"); put("routingKey", "jobs"); put("payload", "x".repeat(60 * 1024)) }
        assertEquals(JsonPrimitive(1), service.registry.dispatch("rmq.publish", atLimit).jsonObject["sent"])
    }

    @Test fun `publish validates fields with the worker messages`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = messageService(transport, backgroundScope)
        suspend fun check(input: String, message: String) {
            val error = service.refusal("rmq.publish", input)
            assertEquals("invalid_params", error.code, input)
            assertEquals(message, error.message, input)
        }
        check("""{"routingKey":"jobs","payload":"x"}""", "vhost must be a string.")
        check("""{"vhost":"/","routingKey":"jobs","payload":3}""", "payload must be a string.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","payloadEncoding":"hex"}""", "payloadEncoding must be string or base64.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","headers":{"a":{"b":1}}}""", "headers.a has an unsupported value.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","headers":[1]}""", "headers must be an object.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","properties":{"priority":true}}""", "properties.priority has an unsupported value.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","properties":{"colour":"red"}}""", "Unknown property \"colour\"; use contentType for content_type.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","properties":{"content_type":"text/plain"}}""", "Unknown property \"content_type\"; use contentType for content_type.")
        check("""{"vhost":"/","routingKey":"jobs","payload":"x","contentType":null}""", "contentType must be a string.")
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `peek in ack mode removes messages and does not count them again`() = runTest {
        val broker = FakeBroker(mutableMapOf("jobs" to MutableList(5) { FakeBroker.Msg("m$it", "string", JsonObject(emptyMap())) }))
        val service = messageService(broker, backgroundScope)
        val acked = service.request("rmq.peek", """{"vhost":"/","queue":"jobs","count":2,"requeue":false}""")
        assertEquals(JsonPrimitive("ack_requeue_false"), broker.calls.last().body!!["ackmode"])
        assertEquals(JsonPrimitive(50000), broker.calls.last().body!!["truncate"])
        assertEquals(listOf("m0", "m1"), acked["messages"]!!.jsonArray.map { it.jsonObject["payload"]!!.jsonPrimitive.content })
        assertEquals(JsonPrimitive(3), acked["remaining"])
        assertEquals(3, broker.queues["jobs"]!!.size)
        val requeued = service.request("rmq.peek", """{"vhost":"/","queue":"jobs","count":500}""")
        assertEquals(JsonPrimitive(100), broker.calls.last().body!!["count"], "count is clamped to 100")
        assertEquals(JsonPrimitive("ack_requeue_true"), broker.calls.last().body!!["ackmode"])
        assertEquals(JsonPrimitive(3), requeued["remaining"])
        assertEquals("queue must be a non-empty string.", service.refusal("rmq.peek", """{"vhost":"/","queue":" "}""").message)
    }

    @Test fun `purge, delete, declare and close send the management requests`() = runTest {
        val broker = FakeBroker(mutableMapOf())
        val service = messageService(broker, backgroundScope)
        val ok = obj("""{"ok":true}""")
        assertEquals(ok, service.request("rmq.purge", """{"vhost":"/","queue":"jobs"}"""))
        assertEquals(FakeBroker.Call("DELETE", "/api/queues/%2F/jobs/contents", null), broker.calls.last())
        assertEquals(ok, service.request("rmq.deleteQueue", """{"vhost":"/","queue":"jobs","ifEmpty":true,"ifUnused":true}"""))
        assertEquals("/api/queues/%2F/jobs", broker.calls.last().path)
        assertEquals(ok, service.request("rmq.declareQueue", """{"vhost":"/","name":"orders","arguments":{"x-max-length":10,"x-queue-type":"quorum"}}"""))
        assertEquals(FakeBroker.Call("PUT", "/api/queues/%2F/orders", obj("""{"durable":true,"auto_delete":false,"arguments":{"x-max-length":10,"x-queue-type":"quorum"}}""")), broker.calls.last())
        service.request("rmq.declareQueue", """{"vhost":"/","name":"tmp","durable":false,"autoDelete":true}""")
        assertEquals(obj("""{"durable":false,"auto_delete":true,"arguments":{}}"""), broker.calls.last().body)
        assertEquals("arguments.x has an unsupported value.", service.refusal("rmq.declareQueue", """{"vhost":"/","name":"q","arguments":{"x":null}}""").message)
        assertEquals(ok, service.request("rmq.closeConnection", """{"name":"127.0.0.1:5000 -> 127.0.0.1:5672"}"""))
        assertEquals(FakeBroker.Call("DELETE", "/api/connections/127.0.0.1%3A5000%20-%3E%20127.0.0.1%3A5672", null), broker.calls.last())
        assertEquals("name must be a non-empty string.", service.refusal("rmq.closeConnection", "{}").message)
    }

    @Test fun `delete options become query parameters and API errors map to host codes`() = runTest {
        val transport = FakeTransport(mapOf(
            "DELETE /api/queues/%2F/jobs?if-empty=true&if-unused=true" to HttpResponseSpec(204, ""),
            "DELETE /api/queues/%2F/busy?if-empty=true" to HttpResponseSpec(400, """{"error":"bad_request","reason":"queue not empty"}"""),
            "DELETE /api/connections/c1" to HttpResponseSpec(403, """{"error":"not_authorised","reason":"no access"}"""),
        ))
        val service = messageService(transport, backgroundScope)
        service.request("rmq.deleteQueue", """{"vhost":"/","queue":"jobs","ifEmpty":true,"ifUnused":true}""")
        val notEmpty = service.refusal("rmq.deleteQueue", """{"vhost":"/","queue":"busy","ifEmpty":true}""")
        assertEquals("invalid_params", notEmpty.code)
        assertTrue(notEmpty.message!!.startsWith("Delete of \"busy\" failed: rejected by RabbitMQ. "), notEmpty.message)
        val denied = service.refusal("rmq.closeConnection", """{"name":"c1"}""")
        assertEquals("not_permitted", denied.code)
        assertTrue(denied.message!!.startsWith("Close connection failed: permission denied for this user. "), denied.message)
        val gone = service.refusal("rmq.purge", """{"vhost":"/","queue":"gone"}""")
        assertEquals("invalid_params", gone.code)
        assertTrue(gone.message!!.startsWith("Purge of \"gone\" failed: not found"), gone.message)
    }

    @Test fun `peek answer reports requeued count and normalizes fields`() {
        val answer = peekAnswer(buildJsonArray {
            add(buildJsonObject { put("payload", "hello"); put("payload_bytes", 5); put("message_count", 7) })
            add(buildJsonObject { put("payload", 3); put("payload_encoding", "base64"); put("properties", JsonArray(emptyList())); put("message_count", 6); put("redelivered", true) })
        }, true)
        assertEquals(JsonPrimitive(8), answer["remaining"])
        val (first, second) = answer["messages"]!!.jsonArray.map { it.jsonObject }
        assertEquals(obj("""{"payload":"hello","encoding":"string","bytes":5,"redelivered":false,"exchange":"","routingKey":"","properties":{},"remaining":7}"""), first)
        assertEquals(obj("""{"payload":"","encoding":"base64","bytes":0,"redelivered":true,"exchange":"","routingKey":"","properties":{},"remaining":6}"""), second)
        assertEquals(JsonPrimitive(6), peekAnswer(buildJsonArray { add(buildJsonObject { put("message_count", 6) }) }, false)["remaining"])
        assertEquals(obj("""{"messages":[],"remaining":0}"""), peekAnswer(JsonArray(emptyList()), true))
    }
}
