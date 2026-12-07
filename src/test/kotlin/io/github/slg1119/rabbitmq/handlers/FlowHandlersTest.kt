package io.github.slg1119.rabbitmq.handlers

// Port of ui/src/handlers/flow.test.ts: one JUnit test per TS case, same descriptions.

import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.FlowEdge
import io.github.slg1119.rabbitmq.domain.FlowGraph
import io.github.slg1119.rabbitmq.service.Connection
import io.github.slg1119.rabbitmq.service.ConnectionSource
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.URLDecoder

/** A stubbed Management API: `routes` maps a pathname to a JSON body or a status code to fail with. */
class StubBroker(private val routes: Map<String, Any>, private val delayMs: Long = 0) : HttpTransport {
    data class Call(val method: String, val path: String, val search: String)
    val calls = mutableListOf<Call>()
    private var open = 0
    var maxOpen = 0
        private set
    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
        val uri = URI.create(request.url)
        calls.add(Call(request.method, uri.rawPath, uri.rawQuery?.let { "?" + URLDecoder.decode(it, Charsets.UTF_8) } ?: ""))
        open++; maxOpen = maxOf(maxOpen, open)
        try {
            if (delayMs > 0) delay(delayMs)
            return when (val body = routes[uri.rawPath]) {
                is Int -> HttpResponseSpec(body, """{"error":"x","reason":"denied"}""")
                is JsonElement -> HttpResponseSpec(200, body.toString())
                else -> HttpResponseSpec(200, if (uri.rawPath == "/api/overview") "{}" else "[]")
            }
        } finally { open-- }
    }
}

class FlowHandlersTest {
    private fun json(text: String) = RmqJson.parseToJsonElement(text)

    private fun broker(mode: String): Map<String, Any> {
        fun stats(value: String) = if (mode == "none") "" else """, "message_stats": $value"""
        return mapOf(
            "/api/overview" to json("""{ "rates_mode": "$mode", "rabbitmq_version": "4.1.0" }"""),
            "/api/queues" to json("""[
              { "name": "orders.created", "vhost": "/", "messages": 12, "consumers": 1, "arguments": { "x-dead-letter-exchange": "orders.dlx" }${stats("""{ "publish_details": { "rate": 6 }, "deliver_get_details": { "rate": 5 } }""")} },
              { "name": "orders.created.dlq", "vhost": "/", "messages": 2, "consumers": 0, "arguments": {} }
            ]"""),
            "/api/exchanges" to json("""[
              { "name": "orders", "vhost": "/", "type": "topic"${stats("""{ "publish_in_details": { "rate": 6 }, "publish_out_details": { "rate": 6 } }""")} },
              { "name": "orders.dlx", "vhost": "/", "type": "fanout" }
            ]"""),
            "/api/bindings" to json("""[
              { "source": "orders", "vhost": "/", "destination": "orders.created", "destination_type": "queue", "routing_key": "order.created" },
              { "source": "orders.dlx", "vhost": "/", "destination": "orders.created.dlq", "destination_type": "queue", "routing_key": "" }
            ]"""),
            "/api/channels" to json("""[{ "name": "app-1 (1)", "vhost": "/", "connection_details": { "name": "app-1" }${stats("""{ "publish_details": { "rate": 6 } }""")} }]"""),
            "/api/connections" to json("""[
              { "name": "app-1", "user": "shop", "peer_host": "10.0.0.9", "client_properties": { "connection_name": "checkout-api" } },
              { "name": "app-2", "user": "shop", "peer_host": "10.0.0.8", "client_properties": { "connection_name": "fulfillment-worker" } }
            ]"""),
            "/api/consumers" to json("""[{ "queue": { "name": "orders.created", "vhost": "/" }, "channel_details": { "name": "app-2 (1)", "connection_name": "app-2" } }]"""),
            "/api/exchanges/%2F/orders" to if (mode == "detailed")
                json("""{ "name": "orders", "vhost": "/", "incoming": [{ "channel_details": { "name": "app-1 (1)", "connection_name": "app-1" }, "stats": { "publish_details": { "rate": 6 } } }], "outgoing": [{ "queue": { "name": "orders.created", "vhost": "/" }, "stats": { "publish_details": { "rate": 5.5 } } }] }""")
            else json("""{ "name": "orders", "vhost": "/", "incoming": [], "outgoing": [] }""")
        )
    }

    private fun connection(vhost: String = "") = Connection(DEFAULT_CONFIG.copy(url = "http://broker.test:15672", vhost = vhost), "pw", false)
    private fun CoroutineScope.flow(stub: StubBroker, vhost: String = "") = FlowService({ connection(vhost) }, ManagementClient(stub), this)
    private val empty = JsonObject(emptyMap())
    private fun ask(vararg pairs: Pair<String, JsonElement>) = JsonObject(pairs.toMap())

    @Test fun `detailed mode - exchange detail incoming outgoing become exact edges, lists are column-filtered GETs`() = runTest {
        val stub = StubBroker(broker("detailed"))
        val g = backgroundScope.flow(stub).tick(ask("expand" to json("""["g:/|orders"]""")))
        assertTrue(g.exact)
        assertEquals("detailed", g.ratesMode)
        assertEquals(FlowEdge("p:checkout-api", "x:/|orders", 6.0, "publish"), g.edges.first { it.kind == "publish" })
        assertEquals(FlowEdge("x:/|orders", "q:/|orders.created", 5.5, "route"), g.edges.first { it.kind == "route" })
        assertEquals("c:fulfillment-worker", g.edges.first { it.kind == "deliver" }.to)
        assertTrue(g.edges.any { it.kind == "deadletter" && it.from == "q:/|orders.created" && it.to == "x:/|orders.dlx" })
        assertTrue(g.edges.any { it.kind == "deadletter" && it.from == "x:/|orders.dlx" && it.to == "q:/|orders.created.dlq" })
        assertEquals(8, g.requests) // overview + 6 lists + 1 detail
        assertEquals(emptyList<StubBroker.Call>(), stub.calls.filter { it.method != "GET" })
        val q = stub.calls.first { it.path == "/api/queues" }
        assertTrue(Regex("^\\?columns=name,vhost,messages,.*message_stats\\.publish_details\\.rate").containsMatchIn(q.search), q.search)
        assertTrue(stub.calls.first { it.path == "/api/consumers" }.search.contains("channel_details.connection_name"))
        // Only the busy exchange gets a detail request.
        assertEquals(listOf("/api/exchanges/%2F/orders"), stub.calls.filter { it.path.startsWith("/api/exchanges/") }.map { it.path })
    }

    @Test fun `basic mode - empty details are noticed once and not fetched again, rates_mode is cached`() = runTest {
        val stub = StubBroker(broker("basic"))
        val flow = backgroundScope.flow(stub)
        val first = flow.tick(empty)
        assertFalse(first.exact)
        assertTrue(Regex("estimated").containsMatchIn(first.notice ?: ""))
        assertEquals(true, first.edges.first { it.kind == "route" }.estimated)
        val second = flow.tick(empty)
        assertEquals(6, second.requests, "six lists, no overview (cached), no details")
        assertEquals(1, stub.calls.count { it.path == "/api/overview" })
        assertEquals(1, stub.calls.count { it.path == "/api/exchanges/%2F/orders" })
    }

    @Test fun `rates_mode none - no detail requests, bindings with zero rates and a notice`() = runTest {
        val stub = StubBroker(broker("none"))
        val g = backgroundScope.flow(stub).tick(empty)
        assertTrue(Regex("rates_mode = none").containsMatchIn(g.notice ?: ""))
        assertTrue(g.edges.isNotEmpty() && g.edges.all { it.rate == 0.0 })
        assertFalse(stub.calls.any { it.path.startsWith("/api/exchanges/") })
    }

    @Test fun `ticks never overlap - identical asks share one flight, others wait their turn`() = runTest {
        val stub = StubBroker(broker("basic"), 15)
        val flow = backgroundScope.flow(stub)
        val (a, b) = listOf(async { flow.tick(empty) }, async { flow.tick(empty) }).awaitAll()
        assertSame(a, b, "the second identical ask joined the first")
        assertEquals(1, stub.calls.count { it.path == "/api/queues" })
        val order = mutableListOf<String>()
        listOf(
            async { flow.tick(ask("maxNodes" to JsonPrimitive(20))).also { order.add("20") } },
            async { flow.tick(ask("maxNodes" to JsonPrimitive(30))).also { order.add("30") } }
        ).awaitAll()
        assertEquals(listOf("20", "30"), order)
        assertEquals(3, stub.calls.count { it.path == "/api/queues" })
        assertTrue(stub.maxOpen <= 7, "at most one tick's requests at once (saw ${stub.maxOpen})")
    }

    @Test fun `vhost scoping, grouping and errors`() = runTest {
        val stub = StubBroker(broker("basic") + ("/api/queues/%2F" to broker("basic").getValue("/api/queues")))
        val flow = backgroundScope.flow(stub)
        val g = flow.tick(ask("vhost" to JsonPrimitive("/"), "maxNodes" to JsonPrimitive(8)))
        assertEquals("/", g.vhost)
        assertTrue(g.nodes.all { it.more == null })
        for (path in listOf("/api/queues/%2F", "/api/exchanges/%2F", "/api/bindings/%2F", "/api/vhosts/%2F/channels", "/api/vhosts/%2F/connections", "/api/consumers/%2F")) {
            assertTrue(stub.calls.any { it.path == path }, path)
        }
        // The configured vhost applies when none is asked for.
        backgroundScope.flow(stub, "staging").tick(null)
        assertTrue(stub.calls.any { it.path == "/api/queues/staging" })
        val bad = runCatching { flow.tick(ask("vhost" to JsonPrimitive(4))) }.exceptionOrNull() as RpcError
        assertEquals("invalid_params", bad.code)
        val badMax = runCatching { flow.tick(ask("maxNodes" to JsonPrimitive("x"))) }.exceptionOrNull() as RpcError
        assertEquals("invalid_params", badMax.code)

        val denied = StubBroker(mapOf("/api/queues" to 401))
        val error = runCatching { backgroundScope.flow(denied).tick(empty) }.exceptionOrNull() as RpcError
        assertEquals("not_permitted", error.code)
        assertTrue(Regex("Live flow failed: authentication failed").containsMatchIn(error.message!!), error.message)
        assertFalse(Regex("pw").containsMatchIn(error.message!!), "no password in errors")
    }

    @Test fun `grouping and expansion reach the model and canonical asks share a flight`() = runTest {
        val queues = JsonArray((0 until 12).map { i ->
            buildJsonObject { put("name", "alpha.$i"); put("vhost", "/"); put("messages", i + 1) }
        })
        val stub = StubBroker(mapOf("/api/overview" to json("""{"rates_mode":"basic"}"""), "/api/queues" to queues), 15)
        val flow = backgroundScope.flow(stub)
        val budget = "maxNodes" to JsonPrimitive(8)
        val plain = flow.tick(ask(budget, "groupBy" to JsonPrimitive("none")))
        assertEquals(12, plain.nodes.size)
        assertFalse(plain.truncated)
        assertTrue(plain.nodes.all { it.group == null && it.more == null })
        val collapsed = flow.tick(ask(budget))
        assertTrue(collapsed.nodes.first { it.id == "g:/|alpha" }.group!!.members.none { it.shown })
        val (expanded, same) = listOf(
            async { flow.tick(ask(budget, "expand" to json("""["g:/|alpha*","unused","g:/|alpha*"]"""))) },
            async { flow.tick(ask(budget, "groupBy" to JsonPrimitive("prefix"), "expand" to json("""["unused","g:/|alpha*"]"""))) }
        ).awaitAll()
        assertSame(expanded, same)
        assertTrue(expanded.nodes.first { it.id == "g:/|alpha" }.group!!.members.all { it.shown })
        assertEquals(3, stub.calls.count { it.path == "/api/queues" })
        for ((field, value) in listOf("groupBy" to JsonPrimitive("bad"), "groupBy" to JsonPrimitive(1),
            "expand" to JsonPrimitive("g:/|alpha"), "expand" to json("[1]"))) {
            val error = runCatching { flow.tick(ask(field to value)) }.exceptionOrNull() as RpcError
            assertEquals("invalid_params", error.code)
        }
        assertEquals(3, stub.calls.count { it.path == "/api/queues" })
        val defaults = flow.tick(ask(budget, "groupBy" to JsonNull, "expand" to JsonNull))
        assertEquals(collapsed.nodes, defaults.nodes)
    }

    @Test fun `the worker registers rmq flow and answers with GET requests only`() = runTest {
        val stub = StubBroker(broker("detailed"))
        val service = RabbitService(TestHost(), stub, backgroundScope)
        service.connections = object : ConnectionSource { override suspend fun connection(): Connection = this@FlowHandlersTest.connection() }
        FlowHandlers.register(service)
        val g = service.registry.dispatch("rmq.flow", ask("maxNodes" to JsonPrimitive(40), "groupBy" to JsonPrimitive("none"))).jsonObject
        assertTrue(g["nodes"]!!.jsonArray.any { it.jsonObject["id"] == JsonPrimitive("q:/|orders.created") })
        assertEquals(emptyList<StubBroker.Call>(), stub.calls.filter { it.method != "GET" })
        // The answer decodes back into the TS shape.
        assertEquals(8, RmqJson.decodeFromJsonElement(FlowGraph.serializer(), g).requests)
    }
}
