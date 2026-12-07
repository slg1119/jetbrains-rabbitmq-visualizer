package io.github.slg1119.rabbitmq.rmqfile

import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class RmqToPublishTest {
    @Test fun mapping() {
        val request = RmqParser.parse("""
            PUBLISH (default) orders
            content_type: application/json
            delivery_mode: 1
            priority: 2
            x-attempt: 3
            repeat: 4

            {"id":"ord_example"}
        """.trimIndent()).single().toPublish("store")
        assertEquals(JsonPrimitive(""), request["exchange"])
        assertEquals(JsonPrimitive("orders"), request["routingKey"])
        assertEquals(JsonPrimitive("store"), request["vhost"])
        assertEquals(JsonPrimitive("application/json"), request["contentType"])
        assertEquals(JsonPrimitive(false), request["persistent"])
        assertEquals(JsonPrimitive(4), request["repeat"])
        assertEquals(JsonObject(mapOf("priority" to JsonPrimitive(2))), request["properties"])
        assertEquals(JsonObject(mapOf("x-attempt" to JsonPrimitive(3))), request["headers"])
        assertEquals(JsonPrimitive("""{"id":"ord_example"}"""), request["payload"])
    }

    @Test fun unsupportedProperties() {
        for (name in listOf("content_encoding", "timestamp", "user_id")) {
            val error = assertThrows(RmqParseException::class.java) {
                RmqParser.parse("PUBLISH orders\n$name: example")
            }
            assertEquals(2, error.line)
            assertTrue(error.message!!.contains(name))
        }
    }

    @Test fun invalidDeliveryMode() {
        assertEquals(2, assertThrows(RmqParseException::class.java) {
            RmqParser.parse("PUBLISH orders\ndelivery_mode: 3")
        }.line)
    }
}
