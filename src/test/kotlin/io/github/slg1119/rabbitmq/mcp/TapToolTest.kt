package io.github.slg1119.rabbitmq.mcp

import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.service.*
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class TapToolTest {
    @Test fun tapRefusedWithoutOptIn() = runTest {
        val broker = StubBroker { error("no broker calls expected") }
        val host = TestHost()
        val tool = createTools(RabbitService(host,broker,backgroundScope)).first { it.name == "rabbitmq_tap" }
        val args = buildJsonObject { put("exchange","events") }
        assertTrue(runCatching { tool.run(args) }.exceptionOrNull()?.message.orEmpty().contains("mcpAllowWrites"))
        host.settings.set("mcpAllowWrites",JsonPrimitive(true))
        host.settings.set("readOnly",JsonPrimitive(true))
        assertTrue(runCatching { tool.run(args) }.exceptionOrNull()?.message.orEmpty().contains("readOnly"))
        assertTrue(broker.calls.isEmpty())
    }
    @Test fun tapCollectsAndDeletesTemporaryQueue() = runTest {
        val broker = StubBroker { request ->
            when {
                request.url.endsWith("/api/exchanges/%2F/events") -> StubBroker.json("""{"name":"events","type":"topic"}""")
                request.url.endsWith("/get") -> StubBroker.json("""[{"payload":"${"x".repeat(5000)}","payload_encoding":"string","payload_bytes":5000,"exchange":"events","routing_key":"order.created"}]""")
                request.method == "PUT" || request.method == "DELETE" || request.url.contains("/api/bindings") -> StubBroker.json("",204)
                request.url.contains("/api/overview") -> StubBroker.json("{}")
                else -> StubBroker.json("[]")
            }
        }
        val host = TestHost().apply { settings.set("mcpAllowWrites",JsonPrimitive(true)) }
        val tool = createTools(RabbitService(host,broker,backgroundScope)).first { it.name == "rabbitmq_tap" }
        val out = tool.run(buildJsonObject { put("exchange","events"); put("seconds",1); put("max_messages",1) }).jsonObject
        val tapQueue = out.getValue("tapQueue").jsonPrimitive.content
        val message = out.getValue("messages").jsonArray.first().jsonObject
        assertEquals(4096,message.getValue("payload").jsonPrimitive.content.length)
        assertTrue(message.getValue("truncated").jsonPrimitive.boolean)
        assertTrue(broker.calls.any { it.method == "DELETE" && it.url.endsWith(tapQueue) })
    }
}
