package io.github.slg1119.rabbitmq.domain

// Port of ui/src/flow-model.test.ts: one JUnit test per TS case, same descriptions.

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import kotlin.math.abs

class FlowModelTest {
    private val baseJson = RmqJson.parseToJsonElement("""
    {
      "queues": [
        { "name": "orders.created", "vhost": "/", "messages": 40, "messages_ready": 30, "messages_unacknowledged": 10, "consumers": 2, "arguments": { "x-dead-letter-exchange": "orders.dlx", "x-dead-letter-routing-key": "orders.created" }, "message_stats": { "publish_details": { "rate": 10 }, "deliver_get_details": { "rate": 9 } } },
        { "name": "orders.created.dlq", "vhost": "/", "messages": 3, "consumers": 0, "arguments": {}, "message_stats": { "publish_details": { "rate": 0.5 } } },
        { "name": "payments.capture", "vhost": "/", "messages": 0, "consumers": 1, "arguments": {}, "message_stats": { "publish_details": { "rate": 4 }, "deliver_get_details": { "rate": 4 } } }
      ],
      "exchanges": [
        { "name": "", "vhost": "/", "type": "direct", "message_stats": { "publish_in_details": { "rate": 0 } } },
        { "name": "amq.topic", "vhost": "/", "type": "topic" },
        { "name": "orders", "vhost": "/", "type": "topic", "message_stats": { "publish_in_details": { "rate": 10 }, "publish_out_details": { "rate": 10 } } },
        { "name": "payments", "vhost": "/", "type": "direct", "message_stats": { "publish_in_details": { "rate": 4 }, "publish_out_details": { "rate": 4 } } },
        { "name": "orders.dlx", "vhost": "/", "type": "direct", "message_stats": { "publish_in_details": { "rate": 0.5 }, "publish_out_details": { "rate": 0.5 } } }
      ],
      "bindings": [
        { "source": "", "vhost": "/", "destination": "orders.created", "destination_type": "queue", "routing_key": "orders.created" },
        { "source": "orders", "vhost": "/", "destination": "orders.created", "destination_type": "queue", "routing_key": "order.*" },
        { "source": "payments", "vhost": "/", "destination": "payments.capture", "destination_type": "queue", "routing_key": "capture" },
        { "source": "orders.dlx", "vhost": "/", "destination": "orders.created.dlq", "destination_type": "queue", "routing_key": "orders.created" }
      ],
      "channels": [
        { "name": "c1 (1)", "vhost": "/", "connection_details": { "name": "c1" }, "message_stats": { "publish_details": { "rate": 10 } } },
        { "name": "c2 (1)", "vhost": "/", "connection_details": { "name": "c2" }, "message_stats": { "publish_details": { "rate": 4 } } },
        { "name": "c3 (1)", "vhost": "/", "connection_details": { "name": "c3" } }
      ],
      "connections": [
        { "name": "c1", "user": "shop", "peer_host": "10.0.0.1", "client_properties": { "connection_name": "checkout-api" } },
        { "name": "c2", "user": "shop", "peer_host": "10.0.0.2", "client_properties": { "connection_name": "payment-gateway" } },
        { "name": "c3", "user": "shop", "peer_host": "10.0.0.3", "client_properties": { "connection_name": "fulfillment-worker" } },
        { "name": "c4", "user": "shop", "peer_host": "10.0.0.4" }
      ],
      "consumers": [
        { "queue": { "name": "orders.created", "vhost": "/" }, "channel_details": { "name": "c3 (1)", "connection_name": "c3" } },
        { "queue": { "name": "orders.created", "vhost": "/" }, "channel_details": { "name": "c4 (1)", "connection_name": "c4" } },
        { "queue": { "name": "payments.capture", "vhost": "/" }, "channel_details": { "name": "c3 (2)", "connection_name": "c3" } }
      ],
      "details": [],
      "ratesMode": "basic"
    }
    """).jsonObject

    private fun base(vararg over: Pair<String, JsonElement>) = JsonObject(baseJson + over)
    private fun json(text: String) = RmqJson.parseToJsonElement(text)
    private val opts = FlowOptions(vhost = "/", warnAt = 1000.0, dangerAt = 10000.0, metric = "messages", now = 1)
    private fun edge(g: FlowGraph, from: String, to: String, kind: String? = null) = g.edges.firstOrNull { it.from == from && it.to == to && (kind == null || it.kind == kind) }
    private fun node(g: FlowGraph, id: String) = g.nodes.firstOrNull { it.id == id }
    private fun node(nodes: List<FlowNode>, id: String) = nodes.firstOrNull { it.id == id }

    @Test fun `normalizes management answers and never throws on junk`() {
        val input = normalizeFlowInput(base())
        assertEquals(3, input.queues.size)
        assertEquals(FlowQueueIn(vhost = "/", name = "orders.created", messages = 40.0, ready = 30.0, unacked = 10.0, consumers = 2.0, publishRate = 10.0, deliverRate = 9.0, dlx = "orders.dlx", dlxKey = "orders.created"), input.queues[0])
        assertEquals("shop@10.0.0.4", input.connections.first { it.name == "c4" }.app)
        assertEquals("basic", input.ratesMode)
        val junk = normalizeFlowInput(json("""{ "queues": [null, 3, { "name": 5 }], "exchanges": "x", "details": [{ "incoming": [{}], "outgoing": [{ "queue": {} }] }], "ratesMode": "weird" }""").jsonObject)
        assertEquals(emptyList<FlowQueueIn>(), junk.queues)
        assertEquals("unknown", junk.ratesMode)
        assertEquals(emptyList<FlowIncomingIn>(), junk.details[0].incoming)
        assertEquals(emptyList<FlowOutgoingIn>(), junk.details[0].outgoing)
    }

    @Test fun `basic rates mode - estimated publish route edges, exact consumer split, DLX chain dashed`() {
        val g = buildFlow(normalizeFlowInput(base()), opts.copy(groupBy = "none"))
        assertFalse(g.exact)
        assertTrue(Regex("estimated").containsMatchIn(g.notice ?: ""))
        // checkout-api publishes 10/s, shared by the busy exchanges by their publish rates.
        val p1 = edge(g, "p:checkout-api", "x:/|orders", "publish")!!
        val p2 = edge(g, "p:checkout-api", "x:/|payments", "publish")!!
        assertTrue(abs(p1.rate - 10.0 * 10 / 14) < 0.02, p1.rate.toString())
        assertTrue(abs(p2.rate - 10.0 * 4 / 14) < 0.02)
        assertEquals(true, p1.estimated)
        // The DLX is not a producer target.
        assertNull(edge(g, "p:checkout-api", "x:/|orders.dlx"))
        // Route: queue publish rate on its active binding; the default-exchange binding is dropped.
        assertEquals(10.0, edge(g, "x:/|orders", "q:/|orders.created", "route")?.rate)
        assertNull(edge(g, "x:/|", "q:/|orders.created"))
        // Deliver: 9/s shared by two consumer apps, one consumer each.
        assertEquals(4.5, edge(g, "q:/|orders.created", "c:fulfillment-worker", "deliver")?.rate)
        assertEquals(4.5, edge(g, "q:/|orders.created", "c:shop@10.0.0.4", "deliver")?.rate)
        assertEquals(4.0, edge(g, "q:/|payments.capture", "c:fulfillment-worker", "deliver")?.rate)
        assertEquals(8.5, node(g, "c:fulfillment-worker")?.rateOut)
        // Dead letters: queue → DLX → DLQ, the DLX → DLQ binding becomes a dead-letter edge.
        assertEquals(0.5, edge(g, "q:/|orders.created", "x:/|orders.dlx", "deadletter")?.rate)
        assertEquals(0.5, edge(g, "x:/|orders.dlx", "q:/|orders.created.dlq", "deadletter")?.rate)
        assertNull(edge(g, "x:/|orders.dlx", "q:/|orders.created.dlq", "route"))
        val dlq = node(g, "q:/|orders.created.dlq")!!
        assertEquals(true, dlq.dlq)
        assertEquals("warning", dlq.tone)
        // Idle system exchanges with no edges are dropped; the default exchange too.
        assertNull(node(g, "x:/|amq.topic"))
        assertNull(node(g, "x:/|"))
        assertEquals(14.5, g.totals.publishRate)
    }

    @Test fun `detailed rates mode - incoming outgoing give exact edges`() {
        val details = json("""[{
          "name": "orders", "vhost": "/",
          "incoming": [{ "channel_details": { "name": "c1 (1)", "connection_name": "c1" }, "stats": { "publish_details": { "rate": 7 } } }, { "channel_details": { "name": "c2 (1)", "connection_name": "c2" }, "stats": { "publish_details": { "rate": 3 } } }],
          "outgoing": [{ "queue": { "name": "orders.created", "vhost": "/" }, "stats": { "publish_details": { "rate": 9.5 } } }]
        }]""")
        val g = buildFlow(normalizeFlowInput(base("details" to details, "ratesMode" to JsonPrimitive("detailed"))), opts.copy(groupBy = "none"))
        assertTrue(g.exact)
        assertNull(g.notice)
        assertEquals(FlowEdge(from = "p:checkout-api", to = "x:/|orders", rate = 7.0, kind = "publish"), edge(g, "p:checkout-api", "x:/|orders", "publish"))
        assertEquals(3.0, edge(g, "p:payment-gateway", "x:/|orders", "publish")?.rate)
        // What details did not explain is still estimated: checkout-api's other 3/s go to payments.
        assertEquals(3.0, edge(g, "p:checkout-api", "x:/|payments", "publish")?.rate)
        assertEquals(true, edge(g, "p:checkout-api", "x:/|payments", "publish")?.estimated)
        val route = edge(g, "x:/|orders", "q:/|orders.created", "route")!!
        assertEquals(9.5, route.rate)
        assertNull(route.estimated)
    }

    @Test fun `rates_mode none - bindings with zero rates and a notice`() {
        fun strip(list: JsonElement?) = JsonArray(list!!.jsonArray.map { JsonObject(it.jsonObject - "message_stats") })
        val raw = base("ratesMode" to JsonPrimitive("none"))
        val g = buildFlow(normalizeFlowInput(JsonObject(raw + mapOf("queues" to strip(raw["queues"]), "exchanges" to strip(raw["exchanges"]), "channels" to strip(raw["channels"])))), opts.copy(groupBy = "none"))
        assertTrue(Regex("rates_mode = none").containsMatchIn(g.notice ?: ""))
        assertEquals("none", g.ratesMode)
        assertNotNull(edge(g, "x:/|orders", "q:/|orders.created", "route"))
        assertTrue(g.edges.all { it.rate == 0.0 })
        assertFalse(g.nodes.any { it.kind == "producer" })
        assertNotNull(edge(g, "x:/|orders.dlx", "q:/|orders.created.dlq", "deadletter"))
    }

    @Test fun `default-exchange dead letters go straight to the DLQ, without a second route edge`() {
        val input = normalizeFlowInput(json("""{
          "queues": [
            { "name": "jobs", "vhost": "/", "messages": 2, "arguments": { "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "jobs.dlq" }, "message_stats": { "publish_details": { "rate": 1 } } },
            { "name": "jobs.dlq", "vhost": "/", "messages": 5, "arguments": {}, "message_stats": { "publish_details": { "rate": 0.2 } } }
          ],
          "ratesMode": "basic"
        }""").jsonObject)
        val g = buildFlow(input, opts.copy(groupBy = "none"))
        assertEquals(0.2, edge(g, "q:/|jobs", "q:/|jobs.dlq", "deadletter")?.rate)
        assertNull(edge(g, "x:/|", "q:/|jobs.dlq"))
        assertEquals(1.0, edge(g, "x:/|", "q:/|jobs", "route")?.rate, "publishes with no binding came through the default exchange")
        assertEquals(true, node(g, "q:/|jobs.dlq")?.dlq)
    }

    @Test fun `thresholds set queue tones`() {
        val g = buildFlow(normalizeFlowInput(json("""{ "queues": [
          { "name": "a", "vhost": "/", "messages": 1500 }, { "name": "b", "vhost": "/", "messages": 20000 }, { "name": "c", "vhost": "/", "messages": 5 }
        ] }""").jsonObject), opts.copy(groupBy = "none"))
        assertEquals(listOf("warning", "danger", "neutral"), g.nodes.map { it.tone })
    }

    @Test fun `node budget never hides any kind or emits more nodes`() {
        val kinds = listOf("producer", "exchange", "queue", "consumer")
        val nodes = kinds.flatMap { kind -> (0 until 55).map { i ->
            FlowNode(id = "$kind:$i", kind = kind, label = i.toString(), rateIn = i.toDouble())
        } }
        val edges = listOf(FlowEdge("exchange:0", "queue:0", 2.0, "route"))
        for (groupBy in listOf("prefix", "none")) {
            val t = truncate(nodes, edges, 8, groupBy = groupBy)
            assertFalse(t.truncated)
            assertEquals(nodes.size, t.nodes.size)
            assertTrue(t.nodes.all { it.more == null && !it.id.startsWith("more:") })
            assertEquals(edges, t.edges)
            assertEquals(kinds.flatMap { List(55) { _ -> it } }, t.nodes.map { it.kind })
        }
    }

    @Test fun `same input gives the same graph, ids stay stable as rates change`() {
        val a = demoGraph(10.0, groupBy = "none")
        val b = demoGraph(10.0, groupBy = "none")
        assertEquals(a, b)
        val later = demoGraph(25.0, groupBy = "none", previous = a.nodes.map { it.id })
        assertEquals(a.nodes.map { it.id }, later.nodes.map { it.id })
    }

    @Test fun `busy exchanges are picked busiest first and capped`() {
        val ex = normalizeFlowInput(buildJsonObject {
            put("exchanges", JsonArray((0 until 40).map { i ->
                buildJsonObject { put("name", "x$i"); put("vhost", "/"); putJsonObject("message_stats") { putJsonObject("publish_in_details") { put("rate", if (i % 3 == 0) 0 else i) } } }
            }))
        }).exchanges
        val (pick, skipped) = busyExchanges(ex, 10)
        assertEquals(10, pick.size)
        assertEquals("x38", pick[0].name)
        assertEquals(26 - 10, skipped)
    }

    @Test fun `tap targets for nodes and edges`() {
        val g = demoGraph(5.0, groupBy = "none")
        assertEquals(FlowTapTarget(vhost = "/", exchange = "orders"), tapTargetOfNode(g.nodes, "x:/|orders"))
        assertEquals(FlowTapTarget(vhost = "/", queue = "payments.capture"), tapTargetOfNode(g.nodes, "q:/|payments.capture"))
        assertNull(tapTargetOfNode(g.nodes, "p:checkout-api"))
        assertEquals(FlowTapTarget(vhost = "/", exchange = "orders", queue = "orders.created"), tapTargetOfEdge(g.nodes, FlowEdge("x:/|orders", "q:/|orders.created", 1.0, "route")))
        assertEquals(FlowTapTarget(vhost = "/", exchange = "orders"), tapTargetOfEdge(g.nodes, FlowEdge("p:checkout-api", "x:/|orders", 1.0, "publish")))
        assertEquals(FlowTapTarget(vhost = "/", queue = "orders.created"), tapTargetOfEdge(g.nodes, FlowEdge("q:/|orders.created", "c:fulfillment-worker", 1.0, "deliver")))
        assertEquals(FlowTapTarget(vhost = "/", queue = "inventory.reserve.dlq"), tapTargetOfEdge(g.nodes, FlowEdge("q:/|inventory.reserve", "q:/|inventory.reserve.dlq", 0.0, "deadletter")))
    }

    @Test fun `helpers - topic matching and maxNodes clamping`() {
        assertTrue(flowTopicMatches("order.*", "order.created"))
        assertTrue(flowTopicMatches("stock.#", "stock"))
        assertTrue(flowTopicMatches("#", "a.b.c"))
        assertFalse(flowTopicMatches("order.*", "order.created.eu"))
        assertEquals(40, clampMaxNodes(null))
        assertEquals(8, clampMaxNodes(2.0))
        assertEquals(200, clampMaxNodes(1e6))
    }

    @Test fun `the fictional demo broker builds a full, exact graph`() {
        val g = demoGraph(12.0, groupBy = "none")
        assertTrue(g.exact)
        assertFalse(g.truncated)
        for (kind in listOf("producer", "exchange", "queue", "consumer")) assertTrue(g.nodes.any { it.kind == kind }, kind)
        assertTrue(g.edges.any { it.kind == "deadletter" })
        assertTrue(demoInput(12.0).queues.all { !Regex("real|prod", RegexOption.IGNORE_CASE).containsMatchIn(it.name) })
        val small = demoGraph(12.0, maxNodes = 12.0, groupBy = "none")
        assertEquals(g, small)
    }

    private val groupOpts = opts.copy(dlqPattern = "dlq$")
    private fun groupedInput() = normalizeFlowInput(buildJsonObject {
        put("queues", JsonArray((0 until 12).map { i ->
            buildJsonObject {
                put("name", if (i == 0) "alpha.dlq" else "alpha:$i")
                put("vhost", "/"); put("messages", i + 1); put("consumers", 2)
                putJsonObject("message_stats") {
                    putJsonObject("publish_details") { put("rate", i + 1) }
                    putJsonObject("deliver_get_details") { put("rate", 1) }
                }
            }
        } + listOf("beta.one" to 20000, "beta.two" to 1, "solo.one" to 1).map { (name, depth) ->
            buildJsonObject { put("name", name); put("vhost", "/"); put("messages", depth) }
        }))
        put("ratesMode", "basic")
    })

    @Test fun `prefix grouping is independent of budget - none shows all queues`() {
        val input = groupedInput()
        val plain = buildFlow(input, groupOpts.copy(maxNodes = 8.0, groupBy = "none"))
        assertFalse(plain.truncated)
        assertEquals(15, plain.nodes.count { it.kind == "queue" })
        assertTrue(plain.nodes.all { it.group == null && it.groupId == null && it.more == null })
        val grouped = buildFlow(input, groupOpts.copy(maxNodes = 8.0))
        assertEquals(plain.totals.nodes, grouped.totals.nodes)
        assertEquals(grouped, buildFlow(input, groupOpts.copy(maxNodes = 200.0)))
        assertTrue(grouped.truncated)
        assertEquals(3, grouped.nodes.count { it.kind == "queue" })
        assertTrue(grouped.nodes.all { it.more == null && !it.id.startsWith("more:") })
    }

    @Test fun `group header aggregates queues reflects hidden loaded DLQ and merges hidden edges`() {
        val g = buildFlow(groupedInput(), groupOpts.copy(maxNodes = 8.0))
        val h = node(g, "g:/|alpha")!!
        assertEquals("queue", h.kind)
        assertEquals("alpha.*", h.label)
        assertEquals("12 queues", h.sub)
        assertEquals("/", h.vhost)
        assertNull(h.name)
        assertEquals(78.0, h.depth)
        assertEquals(78.0, h.rateIn)
        assertEquals(12.0, h.rateOut)
        assertEquals(24.0, h.consumers)
        assertEquals(true, h.dlq)
        assertEquals("danger", h.tone)
        assertEquals(12, h.group?.count)
        assertEquals("alpha", h.group?.prefix)
        assertEquals((12 downTo 1).map { it.toDouble() }, h.group?.members?.map { it.depth })
        assertEquals(emptyList<String>(), h.group?.members?.filter { it.shown }?.map { it.name })
        assertNull(node(g, "q:/|alpha.dlq"))
        assertEquals(78.0, edge(g, "x:/|", h.id)?.rate)
        assertNull(edge(g, "x:/|", "q:/|alpha.dlq"))
        assertNull(tapTargetOfNode(g.nodes, h.id))
        assertNull(tapTargetOfEdge(g.nodes, edge(g, "x:/|", h.id)!!))
        assertFalse(g.nodes.any { it.id == "g:/|solo" })
        assertTrue(g.nodes.indexOf(node(g, "g:/|beta")!!) < g.nodes.indexOf(h))
    }

    @Test fun `expand shows every member - legacy star has identical behavior`() {
        val input = groupedInput()
        val all = buildFlow(input, groupOpts.copy(maxNodes = 8.0, expand = listOf("g:/|alpha")))
        assertEquals(all, buildFlow(input, groupOpts.copy(maxNodes = 8.0, expand = listOf("g:/|alpha*"))))
        assertEquals(12, all.nodes.count { it.groupId == "g:/|alpha" })
        assertTrue(node(all, "g:/|alpha")!!.group!!.members.all { it.shown })
        assertNull(edge(all, "x:/|", "g:/|alpha"))
        assertEquals(1.0, edge(all, "x:/|", "q:/|alpha.dlq")?.rate)
        assertTrue(all.truncated)
        val expanded = buildFlow(input, groupOpts.copy(expand = listOf("g:/|alpha", "g:/|beta")))
        assertFalse(expanded.truncated)
        assertEquals(14, expanded.nodes.count { it.groupId != null })
    }

    @Test fun `all headers remain visible and are ordered by tone depth and sticky preference`() {
        val input = normalizeFlowInput(buildJsonObject {
            put("queues", JsonArray((0 until 20).map { i ->
                buildJsonObject { put("name", "g${i / 2}.$i"); put("vhost", "/"); put("messages", i * 1000) }
            }))
        })
        val g = buildFlow(input, groupOpts.copy(maxNodes = 8.0))
        val headers = g.nodes.filter { it.group != null }
        assertEquals((9 downTo 0).map { "g:/|g$it" }, headers.map { it.id })
        assertEquals(10, g.nodes.size)
        val sticky = buildFlow(input, groupOpts.copy(previous = listOf("g:/|g8")))
        assertEquals("g:/|g8", sticky.nodes.first().id)
    }

    // Kotlin-only: the wire encoding matches what JSON.stringify gave the panel.
    @Test fun `encoded graph writes integral numbers as integers and keeps a null vhost`() {
        val g = buildFlow(normalizeFlowInput(base()), opts.copy(vhost = null, groupBy = "none"))
        val encoded = encodeFlowGraph(g).jsonObject
        assertEquals(JsonNull, encoded["vhost"])
        val queue = encoded["nodes"]!!.jsonArray.map { it.jsonObject }.first { it["id"] == JsonPrimitive("q:/|orders.created") }
        assertEquals("40", queue["depth"].toString())
        assertEquals("10", queue["rateIn"].toString())
        assertFalse(encoded.toString().contains("\"estimated\":null"))
    }
}
