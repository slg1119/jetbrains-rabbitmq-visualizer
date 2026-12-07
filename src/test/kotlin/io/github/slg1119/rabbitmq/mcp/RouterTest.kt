package io.github.slg1119.rabbitmq.mcp

import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class RouterTest {
    private val router = McpRouter(15690, emptyList()) { "test-session" }
    private fun request(body: String, method: String = "POST", host: String = "localhost:15690", origin: String? = null) =
        McpRequest(method,"/mcp",mapOf("host" to host) + (origin?.let { mapOf("origin" to it) } ?: emptyMap()),body)
    @Test fun initialize() = runTest {
        val response = router.route(request("""{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"""))
        assertEquals(200,response.status)
        assertEquals("test-session",response.headers["mcp-session-id"])
        assertEquals("2024-11-05",Json.parseToJsonElement(response.body).jsonObject["result"]!!.jsonObject["protocolVersion"]!!.jsonPrimitive.content)
    }
    @Test fun hostRefused() = runTest { assertEquals(403,router.route(request("{}",host="example.com")).status) }
    @Test fun originRefused() = runTest { assertEquals(403,router.route(request("{}",origin="https://example.com")).status) }
    @Test fun methodRefused() = runTest { assertEquals(405,router.route(request("{}",method="GET")).status) }
    @Test fun parseError() = runTest { assertEquals(400,router.route(request("{")).status) }
    @Test fun emptyBatch() = runTest { assertEquals(400,router.route(request("[]")).status) }
    @Test fun notification() = runTest { assertEquals(202,router.route(request("""{"jsonrpc":"2.0","method":"notifications/initialized"}""")).status) }
    @Test fun batch() = runTest {
        val res = router.route(request("""[{"jsonrpc":"2.0","method":"ping","id":1},{"jsonrpc":"2.0","method":"ping"}]"""))
        assertEquals(1,Json.parseToJsonElement(res.body).jsonArray.size)
    }
    @Test fun unknownVersionFallsBack() = runTest {
        val response = router.route(request("""{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"unknown"}}"""))
        assertEquals("2025-06-18",Json.parseToJsonElement(response.body).jsonObject["result"]!!.jsonObject["protocolVersion"]!!.jsonPrimitive.content)
    }
    @Test fun unknownMethodAndTool() = runTest {
        val response = router.route(request("""[{"jsonrpc":"2.0","id":1,"method":"missing"},{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"missing"}}]"""))
        assertEquals(listOf(-32601,-32602),Json.parseToJsonElement(response.body).jsonArray.map { it.jsonObject["error"]!!.jsonObject["code"]!!.jsonPrimitive.int })
    }
    @Test fun toolCallAndErrors() = runTest {
        val echo = McpTool(buildJsonObject { put("name","echo") }) { it }
        val fail = McpTool(buildJsonObject { put("name","fail") }) { error("failed") }
        val r = McpRouter(15690,listOf(echo,fail))
        val response = r.route(request("""[{"jsonrpc":"2.0","id":1,"method":"tools/list"},{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"a":1}}},{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"fail"}}]"""))
        val results = Json.parseToJsonElement(response.body).jsonArray.map { it.jsonObject["result"]!!.jsonObject }
        assertEquals(2,results[0]["tools"]!!.jsonArray.size)
        assertEquals("""{"a":1}""",results[1]["content"]!!.jsonArray.first().jsonObject["text"]!!.jsonPrimitive.content)
        assertTrue(results[2]["isError"]!!.jsonPrimitive.boolean)
    }
}
