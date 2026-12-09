package io.github.slg1119.rabbitmq.mcp

import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.service.*
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ToolsTest {
    @Test fun namesAndDefaultGate() = runTest {
        val broker = StubBroker { error("should not contact broker") }
        val tools = createTools(RabbitService(TestHost(),broker,backgroundScope))
        assertEquals(15,tools.size)
        for (name in listOf("publish","redrive_dlq","tap")) {
            val failure = runCatching { tools.first { it.name == "rabbitmq_$name" }.run(buildJsonObject {}) }.exceptionOrNull()
            assertTrue(failure?.message.orEmpty().contains("mcpAllowWrites"))
        }
        assertTrue(broker.calls.isEmpty())
    }
    @Test fun listSortedAndLimited() = runTest {
        val broker = StubBroker.polling { """[{"name":"small","messages":1},{"name":"large","messages":8}]""" }
        val tools = createTools(RabbitService(TestHost(),broker,backgroundScope))
        val response = tools.first { it.name == "rabbitmq_list_queues" }.run(buildJsonObject { put("limit",1) }).jsonObject
        assertEquals(2,response["matched"]!!.jsonPrimitive.int)
        assertEquals("large",response["queues"]!!.jsonArray.first().jsonObject["name"]!!.jsonPrimitive.content)
    }
    @Test fun readOnlyRefusesWritesEvenWhenEnabled() = runTest {
        val host = TestHost()
        host.settings.set("mcpAllowWrites",JsonPrimitive(true))
        host.settings.set("readOnly",JsonPrimitive(true))
        val broker = StubBroker { error("should not contact broker") }
        val tools = createTools(RabbitService(host,broker,backgroundScope))
        val failure = runCatching { tools.first { it.name == "rabbitmq_publish" }.run(buildJsonObject {}) }.exceptionOrNull()
        assertTrue(failure?.message.orEmpty().contains("readOnly"))
        assertTrue(broker.calls.isEmpty())
    }
    @Test fun peekRequeuesAndCutsPayload() = runTest {
        val broker = StubBroker { request ->
            if(request.method == "POST") {
                val body = Json.parseToJsonElement(request.body!!).jsonObject
                assertEquals("ack_requeue_true",body["ackmode"]!!.jsonPrimitive.content)
                assertEquals(4096,body["truncate"]!!.jsonPrimitive.int)
                StubBroker.json("""[{"payload":"${"x".repeat(5000)}","payload_encoding":"string","payload_bytes":9000,"message_count":3}]""")
            } else StubBroker.json("[]")
        }
        val tool = createTools(RabbitService(TestHost(),broker,backgroundScope)).first { it.name == "rabbitmq_peek_messages" }
        val out = tool.run(buildJsonObject { put("queue","q"); put("count",1) }).jsonObject
        assertEquals(4,out["queueDepth"]!!.jsonPrimitive.int)
        val m = out["messages"]!!.jsonArray.first().jsonObject
        assertEquals(4096,m["payload"]!!.jsonPrimitive.content.length)
        assertTrue(m["truncated"]!!.jsonPrimitive.boolean)
    }
    @Test fun missingQueueReadable() = runTest {
        val broker = StubBroker { StubBroker.json("""{"reason":"Not Found"}""",404) }
        val tool = createTools(RabbitService(TestHost(),broker,backgroundScope)).first { it.name == "rabbitmq_get_queue" }
        val failure = runCatching { tool.run(buildJsonObject { put("name","gone") }) }.exceptionOrNull()
        assertTrue(failure?.message.orEmpty().startsWith("Not found"))
    }
    @Test fun publishToQueueWhenEnabled() = runTest {
        val broker = StubBroker { request ->
            if(request.url.endsWith("/publish")) {
                assertTrue(request.url.endsWith("/api/exchanges/%2F/amq.default/publish"))
                val body = Json.parseToJsonElement(request.body!!).jsonObject
                assertEquals("q",body["routing_key"]!!.jsonPrimitive.content)
                StubBroker.json("""{"routed":true}""")
            } else StubBroker.json("[]")
        }
        val host = TestHost().apply { settings.set("mcpAllowWrites",JsonPrimitive(true)) }
        val tool = createTools(RabbitService(host,broker,backgroundScope)).first { it.name == "rabbitmq_publish" }
        assertTrue(tool.run(buildJsonObject { put("queue","q"); put("payload","x") }).jsonObject["routed"]!!.jsonPrimitive.boolean)
    }
}
