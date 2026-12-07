package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.handlers.peekAnswer
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class MessageToolsTest {
    @Test fun `fitMessages trims large payloads to a total budget and marks them`() {
        fun msg(payload: String) = buildJsonObject {
            put("payload", payload)
            put("encoding", "string")
            put("bytes", utf8Bytes(payload))
        }
        val result = fitMessages(listOf(msg("small"), msg("한😀".repeat(1000)), msg("x".repeat(10000))), 1000)
        assertEquals("small", result[0]["payload"]!!.jsonPrimitive.content)
        assertEquals(JsonPrimitive(true), result[1]["payloadTruncated"])
        assertEquals(JsonPrimitive(true), result[2]["payloadTruncated"])
        assertTrue(utf8Bytes(buildJsonObject { put("messages", JsonArray(result)); put("remaining", 0) }.toString()) <= 1000)
        assertFalse(result[1]["payload"]!!.jsonPrimitive.content.last().isHighSurrogate())
    }

    @Test fun `peek answer reports requeued count and normalizes fields`() {
        val answer = peekAnswer(buildJsonArray {
            add(buildJsonObject { put("payload", "hello"); put("payload_bytes", 5); put("message_count", 7) })
        }, true)
        assertEquals(JsonPrimitive(8), answer["remaining"])
        assertEquals(JsonPrimitive("string"), answer["messages"]!!.jsonArray[0].jsonObject["encoding"])
    }
}
