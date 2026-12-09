package io.github.slg1119.rabbitmq.mcp

import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.*
import java.util.UUID

const val MCP_PATH = "/mcp"
const val MAX_BODY_BYTES = 1024 * 1024
const val MAX_BATCH = 64
data class McpRequest(val method: String, val path: String, val headers: Map<String, String>, val body: String)
data class McpResponse(val status: Int, val headers: Map<String, String>, val body: String)
data class McpTool(val definition: JsonObject, val run: suspend (JsonObject) -> JsonElement) {
    val name get() = definition.getValue("name").jsonPrimitive.content
}
private fun rpc(id: JsonElement, key: String, value: JsonElement) = buildJsonObject {
    put("jsonrpc", "2.0"); put("id", id); put(key, value)
}
private fun error(id: JsonElement, code: Int, message: String) = rpc(id, "error", buildJsonObject {
    put("code", code); put("message", message)
})
private fun result(text: String, failed: Boolean) = buildJsonObject {
    putJsonArray("content") { add(buildJsonObject { put("type", "text"); put("text", text) }) }
    put("isError", failed)
}
class McpRouter(private val port: Int, private val tools: List<McpTool>, private val sessionId: () -> String = { UUID.randomUUID().toString() }) {
    private val hosts = setOf("127.0.0.1:$port", "localhost:$port")
    private val origins = hosts.map { "http://$it" }
    private fun reply(status: Int, payload: JsonElement, headers: Map<String, String> = emptyMap()) =
        McpResponse(status, headers + ("content-type" to "application/json"), payload.toString())
    private fun refuse(status: Int, message: String, code: Int = -32600, headers: Map<String, String> = emptyMap()) =
        reply(status, error(JsonNull, code, message), headers)
    suspend fun route(req: McpRequest): McpResponse {
        val h = req.headers.mapKeys { it.key.lowercase() }
        if (h["host"]?.lowercase() !in hosts) return refuse(403, "Forbidden: bad Host header.")
        if (h["origin"] != null && h["origin"]?.lowercase() !in origins) return refuse(403, "Forbidden: bad Origin header.")
        if (req.path != MCP_PATH) return refuse(404, "Not found: use POST /mcp.")
        if (req.method != "POST") return refuse(405, "Method not allowed: this server only answers POST.", headers = mapOf("allow" to "POST"))
        if (h["content-type"]?.trim()?.let { !Regex("^application/json\\b", RegexOption.IGNORE_CASE).containsMatchIn(it) } == true)
            return refuse(415, "Content-Type must be application/json.")
        if (req.body.toByteArray().size > MAX_BODY_BYTES) return refuse(413, "Request body is over 1 MiB.")
        val parsed = try { Json.parseToJsonElement(req.body) } catch (_: Exception) { return refuse(400, "Parse error: the body is not JSON.", -32700) }
        val messages = if (parsed is JsonArray) parsed else listOf(parsed)
        if (messages.isEmpty() || messages.size > MAX_BATCH) return refuse(400, "Invalid batch size.")
        val headers = if (messages.any { it is JsonObject && it["method"] == JsonPrimitive("initialize") && "id" in it }) mapOf("mcp-session-id" to sessionId()) else emptyMap()
        val responses = messages.mapNotNull { handle(it) }
        return if (responses.isEmpty()) McpResponse(202, headers, "") else reply(200, if (parsed is JsonArray) JsonArray(responses) else responses.first(), headers)
    }
    private suspend fun handle(raw: JsonElement): JsonElement? {
        val m = raw as? JsonObject ?: return error(JsonNull, -32600, "Invalid JSON-RPC 2.0 message.")
        if (m["jsonrpc"] != JsonPrimitive("2.0")) return error(JsonNull, -32600, "Invalid JSON-RPC 2.0 message.")
        val id = m["id"]
        val method = (m["method"] as? JsonPrimitive)?.takeIf { it.isString }?.content
        if (method == null) {
            if (id != null && ("result" in m || "error" in m)) return null
            return error(id ?: JsonNull, -32600, "Invalid JSON-RPC 2.0 message.")
        }
        if (id == null) return null
        if (id !is JsonPrimitive || id == JsonNull || (!id.isString && id.doubleOrNull?.isFinite() != true)) return error(JsonNull, -32600, "id must be a string or a number.")
        val p = m["params"] as? JsonObject ?: if ("params" in m) return error(id, -32602, "params must be an object.") else buildJsonObject {}
        val response = when (method) {
            "initialize" -> buildJsonObject {
                val asked = (p["protocolVersion"] as? JsonPrimitive)?.content
                put("protocolVersion", if (asked in setOf("2025-11-25","2025-06-18","2025-03-26","2024-11-05")) asked!! else "2025-06-18")
                putJsonObject("capabilities") { putJsonObject("tools") { put("listChanged", false) } }
                putJsonObject("serverInfo") { put("name", "rabbitmq"); put("title", "RabbitMQ Visualizer"); put("version", "1.2.0") }
                put("instructions", MCP_INSTRUCTIONS)
            }
            "ping" -> buildJsonObject {}
            "tools/list" -> buildJsonObject { put("tools", JsonArray(tools.map { it.definition })) }
            "tools/call" -> {
                val name = (p["name"] as? JsonPrimitive)?.takeIf { it.isString }?.content
                val tool = tools.firstOrNull { it.name == name } ?: return error(id, -32602, "Unknown tool: $name")
                val args = p["arguments"]
                if (args != null && args != JsonNull && args !is JsonObject) result("arguments must be an object.", true)
                else try { result(tool.run(args as? JsonObject ?: buildJsonObject {}).toString(), false) }
                catch (e: CancellationException) { throw e }
                catch (e: Exception) { result(e.message ?: "Tool failed.", true) }
            }
            else -> return error(id, -32601, "Method not found: $method")
        }
        return rpc(id, "result", response)
    }
}
