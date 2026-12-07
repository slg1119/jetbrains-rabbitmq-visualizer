package io.github.slg1119.rabbitmq.mcp

import com.sun.net.httpserver.HttpServer
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.runBlocking
import java.net.InetSocketAddress
import java.util.concurrent.Executors
import java.util.WeakHashMap

const val MCP_PORT = 15690
class McpServer(private val server: HttpServer, private val executor: java.util.concurrent.ExecutorService) : AutoCloseable {
    val port get() = server.address.port
    override fun close() { server.stop(0); executor.shutdownNow() }
}
fun serve(port: Int, tools: List<McpTool>, log: (String) -> Unit): McpServer? {
    val server = try { HttpServer.create(InetSocketAddress("127.0.0.1",port),0) }
    catch (e: Exception) { log("MCP server not started: ${e.message}"); return null }
    val executor = Executors.newCachedThreadPool { r -> Thread(r,"rabbitmq-mcp").apply { isDaemon = true } }
    val router = McpRouter(server.address.port,tools)
    server.executor = executor
    server.createContext("/") { exchange ->
        try {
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
    return McpServer(server,executor)
}
private val servers = WeakHashMap<RabbitService,McpServer>()
@Synchronized fun startMcp(service: RabbitService) {
    if(service !in servers) serve(MCP_PORT,createTools(service),service.host::log)?.let { servers[service] = it }
}
@Synchronized fun stopMcp(service: RabbitService) { servers.remove(service)?.close() }
