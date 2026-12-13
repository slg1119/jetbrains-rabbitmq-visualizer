package io.github.slg1119.rabbitmq.rmqfile

import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.domain.PeekMessage
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.Base64

class RmqContentTest {
    private val message = PeekMessage("hello", "string", 5, false, "orders", "orders.created", buildJsonObject {}, 0)
    private fun parse(m: PeekMessage) = RmqParser.parse(rmqContent("Order", "/team", m)).single()

    @Test fun roundTrip() {
        val properties = Json.parseToJsonElement("""{
            "content_type":"application/json","delivery_mode":1,"correlation_id":"trace-1",
            "priority":3,"type":"created","reply_to":"receipts","expiration":"2500","app_id":"shop",
            "message_id":"id-123","headers":{"x-attempt":2,"verified":true,"x-label":"order: created"}
        }""").jsonObject
        val payload = """{"amount":100,"ids":[9007199254740993]}"""
        val req = parse(message.copy(properties = properties, payload = payload))
        assertEquals("Order", req.title)
        assertEquals(2, req.line)
        assertEquals("orders", req.exchange)
        assertEquals("orders.created", req.routingKey)
        assertEquals("/team", req.vhost)
        assertEquals((properties - "headers").mapValues { it.value.jsonPrimitive.content }, req.properties)
        assertEquals(mapOf("x-attempt" to "2", "verified" to "true", "x-label" to "order: created"), req.headers)
        assertTrue('\n' in req.body)
        assertEquals(Json.parseToJsonElement(payload), Json.parseToJsonElement(req.body))
        val publish = req.toPublish()
        assertEquals(properties["headers"], publish["headers"])
        assertEquals(JsonPrimitive(false), publish["persistent"])
        assertEquals(JsonPrimitive(3), publish["properties"]!!.jsonObject["priority"])
    }

    @Test fun defaultExchange() {
        val content = rmqContent("Order", "/", message.copy(exchange = ""))
        assertEquals("### Order\nPUBLISH (default) orders.created\nvhost: /\n\nhello", content)
        assertEquals("", RmqParser.parse(content).single().exchange)
        assertEquals("", parse(message.copy(routingKey = "")).routingKey)
    }

    @Test fun base64TextAndJson() {
        val json = """[{"text":"주문"}]"""
        val req = parse(message.copy(payload = Base64.getEncoder().encodeToString(json.toByteArray()), encoding = "base64"))
        assertTrue(req.body.contains('\n'))
        assertEquals(Json.parseToJsonElement(json), Json.parseToJsonElement(req.body))
        assertEquals(JsonPrimitive("string"), req.toPublish()["payloadEncoding"])
        assertEquals("hello", parse(message.copy(encoding = "base64", payload = "aGVsbG8=")).body)
    }

    @Test fun binaryUsesPublisherTransport() {
        val req = parse(message.copy(payload = "/wAB", encoding = "base64"))
        assertEquals("base64", req.properties["content_encoding"])
        val publish = req.toPublish()
        assertEquals(JsonPrimitive("base64"), publish["payloadEncoding"])
        assertEquals(JsonPrimitive("/wAB"), publish["payload"])
        assertTrue(publish["properties"]!!.jsonObject.isEmpty())
    }

    @Test fun invalidAndUnsafeMessagesFailBeforeSave() {
        for (bad in listOf(
            message.copy(payloadTruncated = true), message.copy(encoding = "base64", payload = "%"),
            message.copy(payload = "hello\n### another\nPUBLISH other key"), message.copy(payload = "{{name}}"),
            message.copy(exchange = "my exchange"), message.copy(routingKey = "a\nrepeat: 100"),
            message.copy(properties = buildJsonObject { put("delivery_mode", 3) }),
            message.copy(properties = buildJsonObject { put("priority", 300) }),
            message.copy(properties = buildJsonObject { putJsonObject("headers") { put("repeat", 50) } }),
            message.copy(properties = buildJsonObject { putJsonObject("headers") { put("x", "text\nvhost: other") } }),
        )) {
            assertEquals("invalid_params", assertThrows(RpcError::class.java) { parse(bad) }.code)
        }
    }
}
