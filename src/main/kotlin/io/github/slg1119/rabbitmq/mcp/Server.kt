package io.github.slg1119.rabbitmq.mcp

import com.sun.net.httpserver.HttpServer
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.runBlocking
import java.net.InetSocketAddress
import java.util.concurrent.Executors
import java.util.WeakHashMap
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonPrimitive

private const val CLIENT_WINDOW_MS = 60_000L
internal const val MCP_INSTRUCTIONS = "Start with queue_overview, then queue_list or queue_get. " +
    "queue_peek requeues messages. On SQS it raises the receive count and refuses queues that could dead-letter. " +
    "Publishing and redrive are writes. These writes can be turned off."

/** Default port: 15690 is the Orca RabbitMQ plugin's MCP server, so both can run side by side. */
const val MCP_PORT = 15691
class McpServer(private val server: HttpServer, private val executor: java.util.concurrent.ExecutorService, private val seen: java.util.concurrent.ConcurrentHashMap<String, Long> = java.util.concurrent.ConcurrentHashMap()) : AutoCloseable {
    val port get() = server.address.port
    /** Clients (by connection) that sent a request in the last minute. */
    fun clients(now: Long = System.currentTimeMillis()): Int { seen.entries.removeIf { now - it.value > CLIENT_WINDOW_MS }; return seen.size }
    override fun close() { server.stop(0); executor.shutdownNow() }
}
fun serve(port: Int, tools: List<McpTool>, log: (String) -> Unit): McpServer? {
    val server = try { HttpServer.create(InetSocketAddress("127.0.0.1",port),0) }
    catch (e: Exception) { log("MCP server not started: ${e.message}"); return null }
    val executor = Executors.newCachedThreadPool { r -> Thread(r,"rabbitmq-mcp").apply { isDaemon = true } }
    val router = McpRouter(server.address.port,tools)
    val seen = java.util.concurrent.ConcurrentHashMap<String, Long>()
    server.executor = executor
    server.createContext("/") { exchange ->
        try {
            exchange.remoteAddress?.let { seen[it.toString()] = System.currentTimeMillis() }
            val bytes = exchange.requestBody.readNBytes(MAX_BODY_BYTES+1)
            val headers = exchange.requestHeaders.entries.associate { it.key.lowercase() to it.value.joinToString(", ") }
            val response = runBlocking { router.route(McpRequest(exchange.requestMethod,exchange.requestURI.path,headers,bytes.toString(Charsets.UTF_8))) }
            response.headers.forEach { (k,v) -> exchange.responseHeaders.set(k,v) }
            exchange.responseHeaders.set("cache-control","no-store")
            val body = response.body.toByteArray()
            exchange.sendResponseHeaders(response.status,if(body.isEmpty()) -1 else body.size.toLong())
            if(body.isNotEmpty()) exchange.responseBody.write(body)
        } catch (e: Exception) { log("MCP request failed: ${e.javaClass.simpleName}"); runCatching { exchange.sendResponseHeaders(500,-1) } }
        finally { exchange.close() }
    }
    server.start()
    log("MCP server listening on http://127.0.0.1:${server.address.port}/mcp")
    return McpServer(server,executor,seen)
}
/** The mcpPort setting (0 = any free port), else MCP_PORT. */
fun mcpPort(service: RabbitService): Int =
    service.host.settings.get("mcpPort")?.jsonPrimitive?.intOrNull?.takeIf { it in 0..65535 } ?: MCP_PORT

private class Running(val server: McpServer?, val port: Int, val subscription: AutoCloseable)
private val servers = WeakHashMap<RabbitService,Running>()
private val lock = Any()

fun startMcp(service: RabbitService) = synchronized(lock) {
    if (service in servers) return
    val port = mcpPort(service)
    val subscription = service.host.settings.onDidChange { key -> if (key == "mcpPort") restartMcp(service) }
    servers[service] = Running(serve(port,createTools(service),service.host::log), port, subscription)
}
/** A changed mcpPort setting moves the server to the new port. */
private fun restartMcp(service: RabbitService) = synchronized(lock) {
    val running = servers[service] ?: return
    val port = mcpPort(service)
    if (port == running.port) return
    running.server?.close()
    servers[service] = Running(serve(port,createTools(service),service.host::log), port, running.subscription)
}
fun stopMcp(service: RabbitService) = synchronized(lock) {
    servers.remove(service)?.let { it.subscription.close(); it.server?.close() }
}
/** The port the service's MCP server listens on, or null when it is not running. */
fun mcpServerPort(service: RabbitService): Int? = synchronized(lock) { servers[service]?.server?.port }

/** The Admin tab's MCP line (rmq.mcpStatus): whether it runs, its address, recent clients, and the write switch. */
fun mcpStatus(service: RabbitService): kotlinx.serialization.json.JsonObject {
    val server = synchronized(lock) { servers[service]?.server }
    return kotlinx.serialization.json.buildJsonObject {
        put("running", kotlinx.serialization.json.JsonPrimitive(server != null))
        put("address", if (server != null) kotlinx.serialization.json.JsonPrimitive("http://127.0.0.1:${server.port}/mcp") else kotlinx.serialization.json.JsonNull)
        put("clients", kotlinx.serialization.json.JsonPrimitive(server?.clients() ?: 0))
        put("allowWrites", kotlinx.serialization.json.JsonPrimitive(service.host.settings.get("mcpAllowWrites") == kotlinx.serialization.json.JsonPrimitive(true)))
    }
}
