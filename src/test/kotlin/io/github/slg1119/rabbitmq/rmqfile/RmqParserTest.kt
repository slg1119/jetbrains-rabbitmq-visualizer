package io.github.slg1119.rabbitmq.rmqfile

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class RmqParserTest {
    @Test fun twoRequests() {
        val requests = RmqParser.parse("""
            ### First
            PUBLISH orders order.created
            vhost: /
            content_type: application/json
            x-trace-id: t-1

            {"message":"### still body"}

            ### Retry
            PUBLISH orders.retry order.created
            x-attempt: 2

            {"orderId":"ord_8F3K2"}
        """.trimIndent())
        assertEquals(2, requests.size)
        assertEquals("First", requests[0].title)
        assertEquals(2, requests[0].line)
        assertEquals("orders", requests[0].exchange)
        assertEquals("order.created", requests[0].routingKey)
        assertEquals("/", requests[0].vhost)
        assertEquals(mapOf("content_type" to "application/json"), requests[0].properties)
        assertEquals(mapOf("x-trace-id" to "t-1"), requests[0].headers)
        assertEquals("""{"message":"### still body"}""", requests[0].body)
        assertEquals("Retry", requests[1].title)
        assertEquals(mapOf("x-attempt" to "2"), requests[1].headers)
        assertEquals(1, requests[1].repeat)
    }

    @Test fun defaultExchangeAndEmptyRoutingKey() {
        val requests = RmqParser.parse("PUBLISH \"\"\n\n### Next\nPUBLISH (default) orders")
        assertEquals("", requests[0].exchange)
        assertEquals("", requests[0].routingKey)
        assertNull(requests[0].vhost)
        assertEquals("", requests[1].exchange)
        assertEquals("orders", requests[1].routingKey)
    }

    @Test fun commentsAndCrLf() {
        val request = RmqParser.parse("# Comment\r\n// Comment\r\nPUBLISH orders\r\n# Header comment\r\nx-test: a:b\r\n\r\nfirst\r\nsecond").single()
        assertEquals(3, request.line)
        assertEquals(mapOf("x-test" to "a:b"), request.headers)
        assertEquals("first\nsecond", request.body)
    }

    @Test fun repeatRange() {
        assertEquals(1000, RmqParser.parse("PUBLISH orders\nrepeat: 1000").single().repeat)
        for (value in listOf("0", "1001", "no")) {
            assertEquals(2, assertThrows(RmqParseException::class.java) {
                RmqParser.parse("PUBLISH orders\nrepeat: $value")
            }.line)
        }
    }

    @Test fun malformedHeader() {
        assertEquals(2, assertThrows(RmqParseException::class.java) {
            RmqParser.parse("PUBLISH orders\nwrong")
        }.line)
    }

    @Test fun variablesAndUnknownLine() {
        assertEquals("t-1", RmqVariables.resolve("{{traceId}}", mapOf("traceId" to "t-1")))
        assertEquals(8, assertThrows(RmqParseException::class.java) {
            RmqVariables.resolve("first\r\n{{missing}}", emptyMap(), 7)
        }.line)
        UUID.fromString(RmqVariables.resolve("{{\$uuid}}", emptyMap()))
        assertTrue(RmqVariables.resolve("{{\$timestamp}}", emptyMap()).toLong() > 0)
        Instant.parse(RmqVariables.resolve("{{\$isoTimestamp}}", emptyMap()))
        assertTrue(RmqVariables.resolve("{{\$randomInt}}", emptyMap()).toInt() in 0..999)
    }

    @Test fun environmentOverlayPrecedence() {
        val environments = RmqVariables.environments(
            """{"dev":{"traceId":"shared","region":"local"},"staging":{"traceId":"stage"}}""",
            """{"dev":{"traceId":"private"},"other":{"traceId":"other"}}""",
        )
        assertEquals(mapOf("traceId" to "private", "region" to "local"), environments["dev"])
        assertEquals(mapOf("traceId" to "stage"), environments["staging"])
        assertEquals(mapOf("traceId" to "other"), environments["other"])
    }
}
