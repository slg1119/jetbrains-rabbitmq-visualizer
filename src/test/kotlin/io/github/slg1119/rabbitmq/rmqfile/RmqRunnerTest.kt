package io.github.slg1119.rabbitmq.rmqfile

import io.github.slg1119.rabbitmq.core.failure
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class RmqRunnerTest {
    private val file = """
        ### Order created
        PUBLISH orders order.created
        x-trace-id: {{traceId}}

        {"orderId": "ord_8F3K2"}

        ### Retry
        PUBLISH orders.retry order.created
        repeat: 3

        {"orderId": "{{missing}}"}
    """.trimIndent()

    private fun answer(sent: Int, routed: Int) = buildJsonObject { put("sent", sent); put("routed", routed); put("unrouted", sent - routed) }

    @Test fun picksTheRequestAtOrAboveALine() {
        val requests = RmqParser.parse(file)
        assertEquals("orders", requestAt(requests, 2)?.exchange)
        assertEquals("orders", requestAt(requests, 4)?.exchange)
        assertEquals("orders.retry", requestAt(requests, 8)?.exchange)
        assertNull(requestAt(requests, 1))
    }

    @Test fun resolvesVariablesAndSendsThePanelShape() = runBlocking {
        val sent = mutableListOf<JsonObject>()
        val first = RmqParser.parse(file).take(1)
        val (lines, error) = runRequests(first, mapOf("traceId" to "t-1"), "/") { sent += it; answer(1, 1) }
        assertNull(error)
        assertEquals(listOf("Published to orders / order.created — routed"), lines)
        assertEquals("t-1", sent.single()["headers"]!!.jsonObject["x-trace-id"]!!.jsonPrimitive.content)
        assertEquals("/", sent.single()["vhost"]!!.jsonPrimitive.content)
    }

    @Test fun unknownVariableStopsBeforeSending() = runBlocking {
        var calls = 0
        val (lines, error) = runRequests(RmqParser.parse(file), mapOf("traceId" to "t-1"), "/") { calls++; answer(1, 0) }
        assertEquals(1, calls)
        assertEquals(listOf("Published to orders / order.created — not routed (no binding matched)"), lines)
        assertTrue(error!!.contains("{{missing}}"), error)
    }

    @Test fun reportsPublisherErrorsWithTheLine() = runBlocking {
        val (lines, error) = runRequests(RmqParser.parse(file).take(1), mapOf("traceId" to "t"), "/") {
            throw failure("not_permitted", "Publish is disabled: the RabbitMQ Visualizer readOnly setting is on.")
        }
        assertTrue(lines.isEmpty())
        assertEquals("Line 2: Publish is disabled: the RabbitMQ Visualizer readOnly setting is on.", error)
    }

    @Test fun describesRepeats() {
        val request = RmqParser.parse(file)[1]
        assertEquals("Published to orders.retry / order.created ×3 — 2 of 3 routed", describe(request, answer(3, 2)))
    }
}
