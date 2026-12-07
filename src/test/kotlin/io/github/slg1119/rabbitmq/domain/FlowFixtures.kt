package io.github.slg1119.rabbitmq.domain

// Port of ui/src/flow/fixtures.ts: the fictional e-commerce broker for the live flow tests. Nothing
// here comes from a real broker. Rates breathe over time so the demo animates like a live one.

import kotlinx.serialization.json.*
import kotlin.math.floor
import kotlin.math.sin

private fun wave(t: Double, seed: Int) = 0.5 + 0.35 * sin(t / 9 + seed) + 0.15 * sin(t / 2.7 + seed * 3)
private fun dl(exchange: String, key: String? = null): Map<String, String> =
    buildMap { put("x-dead-letter-exchange", exchange); if (!key.isNullOrEmpty()) put("x-dead-letter-routing-key", key) }

private data class Q(val name: String, val depth: Int, val consumers: Int, val pub: Double, val del: Double, val args: Map<String, String>? = null)
private val QUEUES = listOf(
    Q("orders.created", 812, 6, 14.0, 15.0, dl("orders.dlx", "orders.created")),
    Q("orders.created.dlq", 24, 0, 0.3, 0.0),
    Q("orders.cancelled", 3, 2, 1.2, 1.2),
    Q("payments.capture", 41, 4, 6.0, 6.4, dl("payments.dlx", "capture")),
    Q("payments.capture.dlq", 0, 0, 0.0, 0.0),
    Q("payments.refund", 0, 2, 0.4, 0.4),
    Q("inventory.reserve", 156, 3, 8.0, 9.0, dl("", "inventory.reserve.dlq")),
    Q("inventory.reserve.dlq", 0, 0, 0.0, 0.0),
    Q("email.send", 97, 2, 4.5, 5.2, dl("notifications.dlx", "email.send")),
    Q("email.send.dlq", 0, 0, 0.0, 0.0),
    Q("sms.send", 6, 1, 1.1, 1.1),
    Q("search.index", 63, 1, 2.5, 3.0),
    Q("analytics.events", 1400, 1, 22.0, 19.0),
    Q("shipping.label", 18, 2, 2.0, 1.8),
    Q("cart.abandoned", 0, 0, 0.0, 0.0)
)
private val EXCHANGES = listOf(
    "" to "direct", "amq.topic" to "topic", "orders" to "topic", "payments" to "direct", "inventory" to "topic",
    "notifications" to "fanout", "events" to "topic", "orders.dlx" to "direct", "payments.dlx" to "direct", "notifications.dlx" to "direct"
)
private val BINDINGS = listOf(
    Triple("orders", "orders.created", "order.created"), Triple("orders", "orders.cancelled", "order.cancelled"),
    Triple("orders", "inventory.reserve", "order.created"), Triple("orders", "shipping.label", "order.paid"),
    Triple("payments", "payments.capture", "capture"), Triple("payments", "payments.refund", "refund"),
    Triple("inventory", "search.index", "stock.#"), Triple("notifications", "email.send", ""), Triple("notifications", "sms.send", ""),
    Triple("events", "analytics.events", "#"), Triple("orders.dlx", "orders.created.dlq", "orders.created"),
    Triple("payments.dlx", "payments.capture.dlq", "capture"), Triple("notifications.dlx", "email.send.dlq", "email.send")
)
private data class P(val app: String, val connections: Int, val perExchange: List<Pair<String, Double>>)
private val PRODUCERS = listOf(
    P("checkout-api", 3, listOf("orders" to 0.62, "payments" to 0.38)),
    P("payment-gateway", 1, listOf("payments" to 0.6, "notifications" to 0.4)),
    P("inventory-service", 2, listOf("inventory" to 1.0)),
    P("storefront-web", 4, listOf("events" to 0.85, "notifications" to 0.15)),
    P("order-service", 2, listOf("orders" to 0.8, "notifications" to 0.2))
)
private val CONSUMERS = listOf(
    "fulfillment-worker" to listOf("orders.created", "shipping.label"),
    "billing-worker" to listOf("payments.capture", "payments.refund", "orders.cancelled"),
    "stock-keeper" to listOf("inventory.reserve"),
    "mailer" to listOf("email.send", "sms.send"),
    "search-indexer" to listOf("search.index"),
    "analytics-sink" to listOf("analytics.events")
)

private fun rate(r: Double) = buildJsonObject { put("rate", r) }

/** Raw Management API answers for the fictional broker at time `t` (seconds). */
fun demoRaw(t: Double): JsonObject {
    fun k(seed: Int) = 0.55 + wave(t, seed) * 0.9
    val queueRates = HashMap<String, Double>()
    val queues = QUEUES.mapIndexed { i, q ->
        val f = k(i)
        val grow = if (q.name == "orders.created.dlq") floor(t / 6).toLong() else Math.round(q.depth * 0.12 * sin(t / 11 + i))
        queueRates[q.name] = q.pub * f
        buildJsonObject {
            put("name", q.name); put("vhost", "/")
            put("messages", maxOf(0L, q.depth + grow)); put("messages_ready", maxOf(0L, q.depth + grow)); put("messages_unacknowledged", Math.round(q.consumers * 2.0))
            put("consumers", q.consumers)
            put("arguments", JsonObject((q.args ?: emptyMap()).mapValues { JsonPrimitive(it.value) }))
            putJsonObject("message_stats") { put("publish_details", rate(q.pub * f)); put("deliver_get_details", rate(q.del * f)) }
        }
    }
    fun queueRate(name: String) = queueRates.getValue(name)
    fun routedFrom(x: String) = BINDINGS.filter { it.first == x }.sumOf { queueRate(it.second) }
    val exchangeIn = HashMap<String, Double>()
    val exchanges = EXCHANGES.map { (name, type) ->
        val out = if (name.isNotEmpty()) routedFrom(name) else queueRate("inventory.reserve.dlq")
        val publishIn = if (name.endsWith(".dlx")) out else out * 0.82
        exchangeIn[name] = publishIn
        buildJsonObject {
            put("name", name); put("vhost", "/"); put("type", type); put("internal", false)
            putJsonObject("message_stats") { put("publish_in_details", rate(publishIn)); put("publish_out_details", rate(out)) }
        }
    }
    val bindings = BINDINGS.map { (source, destination, key) ->
        buildJsonObject { put("source", source); put("vhost", "/"); put("destination", destination); put("destination_type", "queue"); put("routing_key", key) }
    }
    val connections = mutableListOf<JsonObject>()
    val channels = mutableListOf<JsonObject>()
    class Detail(val name: String, val incoming: MutableList<JsonObject> = mutableListOf(), var outgoing: List<JsonObject> = emptyList())
    val details = mutableListOf<Detail>()
    PRODUCERS.forEachIndexed { pi, p ->
        for (c in 0 until p.connections) {
            val conn = "10.0.${pi + 2}.${10 + c}:5${4100 + c} -> 10.0.1.5:5672"
            connections.add(buildJsonObject {
                put("name", conn); put("user", "shop"); put("peer_host", "10.0.${pi + 2}.${10 + c}")
                putJsonObject("client_properties") { put("connection_name", p.app) }
            })
            var total = 0.0
            for ((x, s) in p.perExchange) {
                val xIn = exchangeIn.getValue(x)
                val sharers = PRODUCERS.sumOf { other -> other.perExchange.firstOrNull { it.first == x }?.let { other.connections * it.second } ?: 0.0 }
                val r = xIn * s / sharers
                total += r
                val d = details.firstOrNull { it.name == x } ?: Detail(x).also { details.add(it) }
                d.incoming.add(buildJsonObject {
                    putJsonObject("channel_details") { put("name", "$conn (1)"); put("connection_name", conn) }
                    putJsonObject("stats") { put("publish_details", rate(r)) }
                })
            }
            channels.add(buildJsonObject {
                put("name", "$conn (1)"); put("vhost", "/")
                putJsonObject("connection_details") { put("name", conn) }
                putJsonObject("message_stats") { put("publish_details", rate(total)) }
            })
        }
    }
    // Exact outgoing lists for the two busiest exchanges; the rest stay estimated, as on a real broker past the cap.
    for (d in details.filter { it.name == "orders" || it.name == "events" }) {
        d.outgoing = BINDINGS.filter { it.first == d.name }.map { b ->
            buildJsonObject { putJsonObject("queue") { put("name", b.second); put("vhost", "/") }; putJsonObject("stats") { put("publish_details", rate(queueRate(b.second))) } }
        }
    }
    val consumers = mutableListOf<JsonObject>()
    CONSUMERS.forEachIndexed { ci, (app, qs) ->
        for (i in 0 until 2) {
            val conn = "10.0.${20 + ci}.${30 + i}:5${5200 + i} -> 10.0.1.5:5672"
            connections.add(buildJsonObject {
                put("name", conn); put("user", "shop"); put("peer_host", "10.0.${20 + ci}.${30 + i}")
                putJsonObject("client_properties") { put("connection_name", app) }
            })
            for (q in qs) consumers.add(buildJsonObject {
                putJsonObject("queue") { put("name", q); put("vhost", "/") }
                putJsonObject("channel_details") { put("name", "$conn (1)"); put("connection_name", conn) }
            })
        }
    }
    return buildJsonObject {
        put("queues", JsonArray(queues)); put("exchanges", JsonArray(exchanges)); put("bindings", JsonArray(bindings))
        put("channels", JsonArray(channels)); put("connections", JsonArray(connections)); put("consumers", JsonArray(consumers))
        put("details", JsonArray(details.map { d -> buildJsonObject { put("name", d.name); put("vhost", "/"); put("incoming", JsonArray(d.incoming)); put("outgoing", JsonArray(d.outgoing)) } }))
        put("ratesMode", "detailed")
    }
}

fun demoInput(t: Double): FlowInput = normalizeFlowInput(demoRaw(t))

/** One demo tick, built by the same model as the service's. */
fun demoGraph(t: Double, vhost: String? = null, maxNodes: Double? = null, previous: List<String>? = null, groupBy: String? = null): FlowGraph =
    buildFlow(demoInput(t), FlowOptions(
        vhost = vhost?.ifEmpty { null } ?: "/", maxNodes = maxNodes, metric = "messages", warnAt = 1000.0, dangerAt = 10000.0,
        dlqPattern = "(\\.dlq|\\.dead|[-_.]dlx|[-_]dlq)$", previous = previous, groupBy = groupBy, now = 1_700_000_000_000L + (t * 1000).toLong(), requests = 8
    ))
