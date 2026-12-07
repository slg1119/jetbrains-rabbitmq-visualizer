package io.github.slg1119.rabbitmq.handlers

import com.rabbitmq.client.AMQP
import com.rabbitmq.client.Delivery
import com.rabbitmq.client.Envelope
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.service.StubBroker
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.domain.*
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.Date
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class StreamHandlersTest {
    private val req = """{"vhost":"/","queue":"orders.stream","offset":17,"count":2}"""
    private fun delivery(offset: Long, body: ByteArray) = Delivery(
        Envelope(offset, false, "orders", "orders.created"),
        AMQP.BasicProperties.Builder().headers(mapOf("x-stream-offset" to offset)).contentType("application/json").build(), body
    )
    private class FakeSubscription(private val messages: List<Delivery>, private val wait: Boolean = false) : StreamSubscription {
        val acked = mutableListOf<Long>()
        val closed = CountDownLatch(1)
        private var index = 0
        override fun next(timeoutMs: Long): Delivery? {
            if (index < messages.size) return messages[index++]
            if (wait) Thread.sleep(timeoutMs + 1000)
            return null
        }
        override fun ack(tag: Long) { acked.add(tag) }
        override fun close() { closed.countDown() }
    }
    private fun broker(type: String = "stream") = StubBroker { StubBroker.json("""{"type":"$type"}""") }

    @Test fun `read-only stream browse returns offsets and acknowledges deliveries`() = runTest {
        val broker = broker()
        val sub = FakeSubscription(listOf(delivery(17, "{}".toByteArray()), delivery(18, byteArrayOf(-1))))
        val service = messageService(broker, backgroundScope, readOnly = true)
        StreamHandlers.register(service)
        service.streamBrowser = StreamBrowser(StreamConnector { _, _, vhost, queue, offset, count, _ ->
            assertEquals("/", vhost); assertEquals("orders.stream", queue); assertEquals(17L, offset); assertEquals(2, count)
            sub
        })
        val result = service.request("rmq.streamBrowse", req)
        assertEquals(JsonPrimitive(19), result["nextOffset"])
        val messages = result["messages"]!!.jsonArray
        assertEquals(2, messages.size)
        assertEquals(JsonPrimitive(17), messages[0].jsonObject["offset"])
        assertEquals(JsonPrimitive("{}"), messages[0].jsonObject["payload"])
        assertEquals(JsonPrimitive("base64"), messages[1].jsonObject["encoding"])
        assertEquals(JsonPrimitive("/w=="), messages[1].jsonObject["payload"])
        assertEquals(listOf(17L, 18L), sub.acked)
        assertTrue(sub.closed.await(1, TimeUnit.SECONDS))
        assertEquals(listOf("GET"), broker.calls.map { it.method })
    }

    @Test fun `deadline returns partial results and closes the subscription`() = runTest {
        val sub = FakeSubscription(listOf(delivery(17, "{}".toByteArray())), wait = true)
        val service = messageService(broker(), backgroundScope)
        StreamHandlers.register(service)
        service.streamBrowser = StreamBrowser(StreamConnector { _, _, _, _, _, _, _ -> sub }, timeoutMs = 200)
        val result = service.request("rmq.streamBrowse", req)
        assertEquals(JsonPrimitive(18), result["nextOffset"])
        assertEquals(1, result["messages"]!!.jsonArray.size)
        assertTrue(sub.closed.await(1, TimeUnit.SECONDS))
        assertEquals(listOf(17L), sub.acked)
    }

    @Test fun `broker error never includes password or broker text`() = runTest {
        val service = messageService(broker(), backgroundScope)
        StreamHandlers.register(service)
        service.host.secrets.set("password", "fictional-shop-secret")
        service.streamBrowser = StreamBrowser(StreamConnector { _, password, _, _, _, _, _ -> error("Rejected $password") })
        val error = service.refusal("rmq.streamBrowse", req)
        assertEquals("action_failed", error.code)
        assertEquals("AMQP stream browse failed.", error.message)
        assertNull(error.cause)
    }

    @Test fun `non-stream queue refused before AMQP connection`() = runTest {
        val service = messageService(broker("classic"), backgroundScope)
        StreamHandlers.register(service)
        service.streamBrowser = StreamBrowser(StreamConnector { _, _, _, _, _, _, _ -> throw AssertionError("Must not connect") })
        val error = service.refusal("rmq.streamBrowse", req)
        assertEquals("invalid_params", error.code)
        assertEquals("Stream browsing is only supported for stream queues.", error.message)
    }

    @Test fun `timestamp and default count and explicit null next offset`() = runTest {
        val service = messageService(broker(), backgroundScope)
        StreamHandlers.register(service)
        service.streamBrowser = StreamBrowser(StreamConnector { _, _, _, _, offset, count, _ ->
            assertEquals(Date(123000), offset)
            assertEquals(50, count)
            FakeSubscription(emptyList())
        })
        val result = service.request("rmq.streamBrowse", """{"vhost":"/","queue":"orders.stream","offset":{"timestamp":123}}""")
        assertEquals(JsonNull, result["nextOffset"])
        assertEquals(JsonArray(emptyList()), result["messages"])
    }

    @Test fun `saved AMQP port is validated and stays with the selected profile`() {
        val input = obj("""{"name":"Shop","url":"https://shop.example:15671","amqpPort":5671}""")
        val profile = (validateProfile(input, emptyList()) as ProfileValidation.Valid).profile
        assertEquals(5671, profile.amqpPort)
        val stored = parseProfiles(JsonArray(listOf(JsonObject(input + ("id" to JsonPrimitive(profile.id)))))).single()
        assertEquals(5671, applyProfile(Config(), Resolved.Saved(stored)).amqpPort)
        val edited = (validateProfile(JsonObject(input - "amqpPort" + ("id" to JsonPrimitive(profile.id))), listOf(profile)) as ProfileValidation.Valid).profile
        assertEquals(5671, edited.amqpPort)
        assertTrue(validateProfile(JsonObject(input + ("amqpPort" to JsonPrimitive(65536))), emptyList()) is ProfileValidation.Invalid)
        assertNull(applyProfile(Config(amqpPort = 5671), Resolved.Saved(profile.copy(amqpPort = null))).amqpPort)
    }

    @Test fun `invalid offsets and counts refused before HTTP lookup`() = runTest {
        val broker = broker()
        val service = messageService(broker, backgroundScope)
        StreamHandlers.register(service)
        for (bad in listOf("\"1\"", "-1", "1.5", "9007199254740992", "{}", "true")) {
            assertEquals("invalid_params", service.refusal("rmq.streamBrowse", """{"vhost":"/","queue":"orders.stream","offset":$bad}""").code)
        }
        for (bad in listOf("0", "201", "1.5", "\"2\"", "{}", "true")) {
            assertEquals("invalid_params", service.refusal("rmq.streamBrowse", """{"vhost":"/","queue":"orders.stream","offset":"first","count":$bad}""").code)
        }
        assertTrue(broker.calls.isEmpty())
    }
}
