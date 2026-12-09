package io.github.slg1119.rabbitmq.mcp

import org.junit.jupiter.api.Assertions.*
import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.service.StubBroker
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

class ServerTest {
    @Test fun localHttpAndBusyPort() {
        val messages = mutableListOf<String>()
        serve(0,emptyList(),messages::add)!!.use { server ->
            val req = HttpRequest.newBuilder(URI("http://127.0.0.1:${server.port}/mcp"))
                .header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString("""{"jsonrpc":"2.0","method":"initialize","id":1}""")).build()
            val response = HttpClient.newHttpClient().send(req,HttpResponse.BodyHandlers.ofString())
            assertEquals(200,response.statusCode())
            assertTrue(response.headers().firstValue("mcp-session-id").isPresent)
            assertNull(serve(server.port,emptyList(),messages::add))
            assertTrue(messages.any { it.contains("not started") })
        }
    }
    @Test fun realHttpListsToolsAndCallsOverview() {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            val service = RabbitService(TestHost(),StubBroker.polling { """[{"name":"jobs","messages":3}]""" },scope)
            serve(0,createTools(service),{})!!.use { server ->
                val client = HttpClient.newHttpClient()
                fun call(method: String, params: String = "{}"): JsonObject {
                    val req = HttpRequest.newBuilder(URI("http://127.0.0.1:${server.port}/mcp"))
                        .header("Content-Type","application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("""{"jsonrpc":"2.0","method":"$method","params":$params,"id":1}""")).build()
                    val response = client.send(req,HttpResponse.BodyHandlers.ofString())
                    assertEquals(200,response.statusCode())
                    return Json.parseToJsonElement(response.body()).jsonObject.getValue("result").jsonObject
                }
                assertEquals(15,call("tools/list").getValue("tools").jsonArray.size)
                assertEquals(
                    "Start with queue_overview, then queue_list or queue_get. queue_peek requeues messages. " +
                        "On SQS it raises the receive count and refuses queues that could dead-letter. " +
                        "Publishing and redrive are writes. These writes can be turned off.",
                    call("initialize").getValue("instructions").jsonPrimitive.content
                )
                val answer = call("tools/call","""{"name":"rabbitmq_overview"}""")
                assertFalse(answer.getValue("isError").jsonPrimitive.boolean)
                val overview = Json.parseToJsonElement(answer.getValue("content").jsonArray.first().jsonObject.getValue("text").jsonPrimitive.content).jsonObject
                assertEquals(3,overview.getValue("totals").jsonObject.getValue("messages").jsonPrimitive.int)
            }
        } finally { scope.cancel() }
    }

    @Test fun `mcpPort setting picks the port and moves the server when it changes`() {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val host = TestHost()
        val service = RabbitService(host,StubBroker.polling { "[]" },scope)
        try {
            assertEquals(MCP_PORT, mcpPort(service))
            host.settings.set("mcpPort",JsonPrimitive(0))
            startMcp(service)
            val first = mcpServerPort(service)!!
            assertTrue(first > 0)
            val next = java.net.ServerSocket(0).use { it.localPort }
            host.settings.set("mcpPort",JsonPrimitive(next))
            assertEquals(next, mcpServerPort(service))
            host.settings.set("mcpPort",JsonPrimitive(70000))
            assertEquals(MCP_PORT, mcpPort(service), "out-of-range values fall back to the default")
        } finally { stopMcp(service); scope.cancel() }
        assertNull(mcpServerPort(service))
    }
}
