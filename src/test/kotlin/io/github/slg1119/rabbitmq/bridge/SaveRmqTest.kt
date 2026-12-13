package io.github.slg1119.rabbitmq.bridge

import io.github.slg1119.rabbitmq.client.FakeTransport
import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.rmqfile.RmqParser
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.service.obj
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class SaveRmqTest {
    private val input = obj("""{
        "title":"Order", "queue":"orders.created", "vhost":"/",
        "message":{"payload":"hello","encoding":"string","bytes":5,"redelivered":false,"exchange":"",
                   "routingKey":"orders.created","properties":{},"remaining":0}
    }""")
    private fun changed(key: String, value: JsonElement): JsonObject {
        val message = JsonObject(input.getValue("message").jsonObject + (key to value))
        return JsonObject(input + ("message" to message))
    }

    @Test fun wiredOnlyAndBothEnvelopes() = runTest {
        val service = RabbitService(TestHost(), FakeTransport(emptyMap()), backgroundScope)
        val missing = BridgeRouter(service, diffMessages = {})
        val saved = mutableListOf<MessageText>()
        val router = BridgeRouter(service, saveRmq = { saved.add(it); "rabbitmq/messages/Order.rmq" })
        assertEquals(obj("""{"capabilities":["diffMessages"]}"""), missing.dispatch("ide.capabilities", input)["value"])
        assertEquals(JsonPrimitive("not_found"), missing.dispatch("ide.saveRmq", input)["error"]!!.jsonObject["code"])
        assertEquals(obj("""{"capabilities":["saveRmq"]}"""), router.dispatch("ide.capabilities", input)["value"])
        val wrapped = buildJsonObject { put("name", "ide.saveRmq"); put("input", changed("payloadTruncated", JsonPrimitive(false))) }
        for (result in listOf(router.dispatch("ide.saveRmq", input), router.dispatch("plugin.request", wrapped))) {
            assertEquals(obj("""{"ok":true,"value":{"path":"rabbitmq/messages/Order.rmq"}}"""), result)
        }
        assertEquals(2, saved.size)
        for (message in saved) {
            assertEquals("Order", message.title)
            val request = RmqParser.parse(message.content).single()
            assertEquals("hello", request.body)
            assertEquals("orders.created", request.routingKey)
            assertEquals("/", request.vhost)
        }
    }

    @Test fun rejectInvalidFieldsBeforeWriting() = runTest {
        var calls = 0
        val router = BridgeRouter(RabbitService(TestHost(), FakeTransport(emptyMap()), backgroundScope),
            saveRmq = { calls++; "" })
        suspend fun invalid(params: JsonObject): JsonObject {
            val error = router.dispatch("ide.saveRmq", params).getValue("error").jsonObject
            assertEquals(JsonPrimitive("invalid_params"), error["code"])
            return error
        }
        val trimmed = invalid(changed("payloadTruncated", JsonPrimitive(true)))
        assertEquals(JsonPrimitive("The payload was trimmed"), trimmed["message"])
        for (field in input.keys) invalid(JsonObject(input - field))
        for (field in input.getValue("message").jsonObject.keys) invalid(changed(field, JsonNull))
        for ((field, bad) in listOf(
            "title" to JsonPrimitive("x".repeat(121)), "title" to JsonPrimitive(""), "vhost" to JsonPrimitive(1),
            "queue" to JsonPrimitive(false), "message" to JsonPrimitive("hello"), "title" to JsonPrimitive("x\n### bad"),
        )) invalid(JsonObject(input + (field to bad)))
        for ((field, bad) in listOf(
            "payload" to JsonPrimitive(false), "encoding" to JsonPrimitive("binary"), "bytes" to JsonPrimitive("1"),
            "remaining" to JsonPrimitive(0.5), "remaining" to JsonPrimitive(-1), "redelivered" to JsonPrimitive("true"),
            "payloadTruncated" to JsonPrimitive("false"), "properties" to JsonArray(emptyList()),
            "exchange" to JsonPrimitive(123), "routingKey" to JsonPrimitive(true),
        )) invalid(changed(field, bad))
        assertEquals(0, calls)
    }
}
