package io.github.slg1119.rabbitmq.domain

// Port of ui/src/flow-model.ts (Orca plugin v1.2.0): pure graph building for the live flow view.
// Producers → exchanges → queues → consumers with msg/s on every edge, ranked and truncated to a node
// budget. Exact edges come from exchange details (`incoming` per channel, `outgoing` per queue, which
// RabbitMQ fills only with management.rates_mode = detailed). Everything else is estimated from
// bindings and the per-object rates every rates mode has, and marked `estimated`.

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.text.Collator
import java.util.Locale
import kotlin.math.abs
import kotlin.math.floor
import kotlin.math.log10
import kotlin.math.max
import kotlin.math.min

/** Node kinds: producer, exchange, queue, consumer. */
typealias FlowNodeKind = String
/** Edge kinds: publish, route, deliver, deadletter. */
typealias FlowEdgeKind = String
/** Tones: neutral, warning, danger. */
typealias FlowTone = String
/** Rates modes: none, basic, detailed, unknown. */
typealias RatesMode = String

@Serializable
data class FlowNode(
    /** Stable between ticks: `p:<app>`, `x:<vhost>|<name>`, `q:<vhost>|<name>`, `c:<app>`, `more:<kind>`. */
    val id: String,
    val kind: FlowNodeKind,
    val label: String,
    /** Second line: vhost, exchange type, instance count. */
    var sub: String? = null,
    /** Queues: messages (ready + unacked). "+N more" queues: their sum. */
    var depth: Double? = null,
    /** msg/s in: publish (queue, exchange), 0 for producers. */
    var rateIn: Double? = null,
    /** msg/s out: deliver/get (queue), routed (exchange), published (producer), received (consumer). */
    var rateOut: Double? = null,
    var tone: FlowTone? = null,
    /** Queues: consumers attached. Producer/consumer groups: connections in the group. */
    var consumers: Double? = null,
    /** Queues that are dead-letter targets (or match the dead-letter regex). */
    var dlq: Boolean? = null,
    /** Exchanges and queues: their real vhost and name (the tap target). */
    var vhost: String? = null,
    var name: String? = null,
    /** "+N more" nodes: how many were collapsed. */
    var more: Int? = null,
    val group: FlowGroup? = null,
    var groupId: String? = null
)

@Serializable
data class FlowGroup(val prefix: String, val count: Int, val members: List<FlowGroupMember>)

@Serializable
data class FlowGroupMember(val id: String, val name: String, val depth: Double, val dlq: Boolean, val tone: FlowTone, val shown: Boolean)

@Serializable
data class FlowEdge(
    val from: String,
    val to: String,
    /** msg/s, exact or estimated. */
    var rate: Double,
    val kind: FlowEdgeKind,
    /** True when the rate is derived (bindings, shares) rather than read per channel/queue. */
    var estimated: Boolean? = null
)

@Serializable
data class FlowTotals(val nodes: Int, val publishRate: Double, val deliverRate: Double)

@Serializable
data class FlowGraph(
    val ts: Long,
    /** The vhost read, or null for all vhosts (encodeFlowGraph always writes it). */
    val vhost: String?,
    val nodes: List<FlowNode>,
    val edges: List<FlowEdge>,
    /** Some nodes were collapsed into "+N more" nodes. */
    val truncated: Boolean,
    val ratesMode: RatesMode,
    /** Some edges came from exchange details (rates_mode detailed). */
    val exact: Boolean,
    /** Shown above the graph (rates off, estimated rates, details capped). */
    val notice: String? = null,
    /** Before truncation. */
    val totals: FlowTotals,
    /** Management API requests this tick made. */
    val requests: Int
)

// ---------------------------------------------------------------------------
// Normalized input (worker side)

data class FlowQueueIn(
    val vhost: String,
    val name: String,
    val messages: Double,
    val ready: Double,
    val unacked: Double,
    val consumers: Double,
    val publishRate: Double,
    val deliverRate: Double,
    /** `x-dead-letter-exchange`; '' is the default exchange, null when the queue does not dead-letter. */
    val dlx: String?,
    val dlxKey: String?
)
data class FlowExchangeIn(val vhost: String, val name: String, val type: String, val internal: Boolean, val rateIn: Double, val rateOut: Double)
data class FlowBindingIn(val vhost: String, val source: String, val destination: String, val destinationType: String, val routingKey: String)
data class FlowChannelIn(val name: String, val vhost: String, val connection: String, val publishRate: Double)
/** `app` is what groups producers and consumers: client connection_name, else user@host. */
data class FlowConnectionIn(val name: String, val app: String)
data class FlowConsumerIn(val vhost: String, val queue: String, val connection: String, val channel: String)
data class FlowIncomingIn(val channel: String, val connection: String, val rate: Double)
data class FlowOutgoingIn(val vhost: String, val queue: String, val rate: Double)
data class FlowDetailIn(val vhost: String, val exchange: String, val incoming: List<FlowIncomingIn>, val outgoing: List<FlowOutgoingIn>)
data class FlowInput(
    val queues: List<FlowQueueIn> = emptyList(),
    val exchanges: List<FlowExchangeIn> = emptyList(),
    val bindings: List<FlowBindingIn> = emptyList(),
    val channels: List<FlowChannelIn> = emptyList(),
    val connections: List<FlowConnectionIn> = emptyList(),
    val consumers: List<FlowConsumerIn> = emptyList(),
    /** Details of busy exchanges; empty `incoming`/`outgoing` lists are ignored. */
    val details: List<FlowDetailIn> = emptyList(),
    val ratesMode: RatesMode = "unknown"
)
data class FlowOptions(
    val vhost: String?,
    val maxNodes: Double? = null,
    val metric: String? = null,
    val warnAt: Double? = null,
    val dangerAt: Double? = null,
    val dlqPattern: String? = null,
    /** Node ids kept last tick: they stay ahead of equally busy newcomers (no flicker). */
    val previous: List<String>? = null,
    /** Busy exchanges whose details were not fetched (cap). */
    val detailsSkipped: Int? = null,
    val now: Long? = null,
    val requests: Int? = null,
    val groupBy: String? = null,
    val expand: List<String>? = null
)

const val DEFAULT_MAX_NODES = 40
const val MIN_MAX_NODES = 8
const val MAX_MAX_NODES = 200
/** Exchange details fetched per tick, busiest first. */
const val MAX_DETAILS = 30
val KIND_ORDER: List<FlowNodeKind> = listOf("producer", "exchange", "queue", "consumer")

private fun obj(v: JsonElement?): JsonObject = v as? JsonObject ?: JsonObject(emptyMap())
private fun str(v: JsonElement?): String = (v as? JsonPrimitive)?.takeIf { it.isString }?.content ?: ""
private fun num(v: JsonElement?): Double {
    val d = finiteNumber(v) ?: return 0.0
    return if (d > 0) d else 0.0
}
private fun arr(v: JsonElement?): List<JsonElement?> = (v as? JsonArray)?.toList() ?: emptyList()
private fun rateOf(stats: JsonElement?, key: String) = num(obj(obj(stats)[key])["rate"])

/** A finite JSON number, else null (TS `typeof v === 'number' && Number.isFinite(v)`). */
fun finiteNumber(v: JsonElement?): Double? {
    val p = v as? JsonPrimitive ?: return null
    if (p.isString || p is JsonNull || p.booleanOrNull != null) return null
    return p.doubleOrNull?.takeIf { it.isFinite() }
}

fun clampMaxNodes(value: Double?): Int {
    if (value == null || !value.isFinite()) return DEFAULT_MAX_NODES
    return max(MIN_MAX_NODES.toDouble(), min(MAX_MAX_NODES.toDouble(), floor(value))).toInt()
}

fun parseRatesMode(value: JsonElement?): RatesMode {
    val s = (value as? JsonPrimitive)?.takeIf { it.isString }?.content
    return if (s == "none" || s == "basic" || s == "detailed") s else "unknown"
}

/** Management API answers → typed input. Unknown shapes become empty values, never throws. */
fun normalizeFlowInput(raw: JsonObject): FlowInput {
    val queues = arr(raw["queues"]).map(::obj).map { q ->
        val args = obj(q["arguments"])
        val dlx = (args["x-dead-letter-exchange"] as? JsonPrimitive)?.takeIf { it.isString }?.content
        val key = (args["x-dead-letter-routing-key"] as? JsonPrimitive)?.takeIf { it.isString }?.content
        val stats = obj(q["message_stats"])
        FlowQueueIn(
            vhost = str(q["vhost"]).ifEmpty { "/" },
            name = str(q["name"]),
            messages = num(q["messages"]),
            ready = num(q["messages_ready"]),
            unacked = num(q["messages_unacknowledged"]),
            consumers = num(q["consumers"]),
            publishRate = rateOf(stats, "publish_details"),
            deliverRate = rateOf(stats, "deliver_get_details"),
            dlx = dlx,
            dlxKey = if (!key.isNullOrEmpty()) key else null
        )
    }.filter { it.name.isNotEmpty() }
    val exchanges = arr(raw["exchanges"]).map(::obj).map { e ->
        val stats = obj(e["message_stats"])
        FlowExchangeIn(
            vhost = str(e["vhost"]).ifEmpty { "/" }, name = str(e["name"]), type = str(e["type"]).ifEmpty { "direct" },
            internal = e["internal"] == JsonPrimitive(true),
            rateIn = rateOf(stats, "publish_in_details"), rateOut = rateOf(stats, "publish_out_details")
        )
    }
    val bindings = arr(raw["bindings"]).map(::obj).map { b ->
        FlowBindingIn(
            vhost = str(b["vhost"]).ifEmpty { "/" }, source = str(b["source"]), destination = str(b["destination"]),
            destinationType = if (str(b["destination_type"]) == "exchange") "exchange" else "queue",
            routingKey = str(b["routing_key"])
        )
    }.filter { it.destination.isNotEmpty() }
    val channels = arr(raw["channels"]).map(::obj).map { c ->
        FlowChannelIn(
            name = str(c["name"]), vhost = str(c["vhost"]).ifEmpty { "/" }, connection = str(obj(c["connection_details"])["name"]),
            publishRate = rateOf(c["message_stats"], "publish_details")
        )
    }.filter { it.name.isNotEmpty() }
    val connections = arr(raw["connections"]).map(::obj).map { c ->
        val props = obj(c["client_properties"])
        val host = str(c["peer_host"])
        val user = str(c["user"])
        val app = str(props["connection_name"]).ifEmpty { null }
            ?: (if (user.isNotEmpty() && host.isNotEmpty()) "$user@$host" else host.ifEmpty { user }).ifEmpty { null }
            ?: str(props["product"]).ifEmpty { null }
            ?: str(c["name"])
        FlowConnectionIn(name = str(c["name"]), app = app)
    }.filter { it.name.isNotEmpty() }
    val consumers = arr(raw["consumers"]).map(::obj).map { c ->
        val queue = obj(c["queue"])
        val channel = obj(c["channel_details"])
        FlowConsumerIn(vhost = str(queue["vhost"]).ifEmpty { "/" }, queue = str(queue["name"]), connection = str(channel["connection_name"]), channel = str(channel["name"]))
    }.filter { it.queue.isNotEmpty() }
    val details = arr(raw["details"]).map(::obj).map { d ->
        FlowDetailIn(
            vhost = str(d["vhost"]).ifEmpty { "/" },
            exchange = str(d["name"]),
            incoming = arr(d["incoming"]).map(::obj).map { i ->
                val ch = obj(i["channel_details"])
                FlowIncomingIn(channel = str(ch["name"]), connection = str(ch["connection_name"]), rate = rateOf(i["stats"], "publish_details"))
            }.filter { it.channel.isNotEmpty() || it.connection.isNotEmpty() },
            outgoing = arr(d["outgoing"]).map(::obj).map { o ->
                val q = obj(o["queue"])
                FlowOutgoingIn(vhost = str(q["vhost"]).ifEmpty { str(d["vhost"]) }.ifEmpty { "/" }, queue = str(q["name"]), rate = rateOf(o["stats"], "publish_details"))
            }.filter { it.queue.isNotEmpty() }
        )
    }
    return FlowInput(queues, exchanges, bindings, channels, connections, consumers, details, parseRatesMode(raw["ratesMode"]))
}

/** JS `localeCompare` stand-in for stable tie-breaking. */
private val localeCollator: Collator = Collator.getInstance(Locale.ROOT)

data class BusyExchanges(val pick: List<FlowExchangeIn>, val skipped: Int)

/** Busy exchanges worth a detail request, busiest first (ties by name, so the cap is stable). */
fun busyExchanges(exchanges: List<FlowExchangeIn>, cap: Int = MAX_DETAILS): BusyExchanges {
    val busy = exchanges.filter { it.rateIn > 0 }.sortedWith { a, b ->
        val byRate = b.rateIn.compareTo(a.rateIn)
        if (byRate != 0) byRate else localeCollator.compare(keyOf(a.vhost, a.name), keyOf(b.vhost, b.name))
    }
    return BusyExchanges(busy.take(cap), max(0, busy.size - cap))
}

// ---------------------------------------------------------------------------
// Graph building

private fun keyOf(vhost: String, name: String) = "$vhost|$name"
fun exchangeId(vhost: String, name: String) = "x:${keyOf(vhost, name)}"
fun queueId(vhost: String, name: String) = "q:${keyOf(vhost, name)}"
fun producerId(app: String) = "p:$app"
fun consumerId(app: String) = "c:$app"
fun moreId(kind: FlowNodeKind) = "more:$kind"
private fun edgeKey(from: String, to: String, kind: FlowEdgeKind) = "$from>$to>$kind"

private fun safeRegExp(source: String?): Regex? {
    if (source == null || source.isBlank()) return null
    return runCatching { Regex(source, RegexOption.IGNORE_CASE) }.getOrNull()
}

/** AMQP topic match: `*` one word, `#` zero or more. */
fun flowTopicMatches(pattern: String, key: String): Boolean {
    val p = pattern.split('.')
    val k = key.split('.')
    fun go(i: Int, j: Int): Boolean {
        if (i == p.size) return j == k.size
        if (p[i] == "#") {
            for (n in j..k.size) if (go(i + 1, n)) return true
            return false
        }
        if (j == k.size) return false
        return (p[i] == "*" || p[i] == k[j]) && go(i + 1, j + 1)
    }
    return if (p.size <= 32 && k.size <= 64) go(0, 0) else false
}

private fun bindingMatches(type: String, bindingKey: String, routingKey: String?): Boolean {
    if (routingKey == null) return true // dead-lettered messages keep their own keys: any binding may take them
    if (type == "fanout" || type == "headers") return true
    if (type == "topic") return flowTopicMatches(bindingKey, routingKey)
    return bindingKey == routingKey
}

private fun queueTone(q: FlowQueueIn, isDlq: Boolean, o: FlowOptions): FlowTone {
    val value = if (o.metric == "ready") q.ready else if (o.metric == "unacked") q.unacked else q.messages
    val danger = o.dangerAt ?: 0.0
    val warn = o.warnAt ?: 0.0
    if (danger > 0 && value >= danger) return "danger"
    if (warn > 0 && value >= warn) return "warning"
    if (isDlq && q.messages > 0) return "warning"
    return "neutral"
}

private fun round(n: Double): Double = Math.round(n * 100) / 100.0

/** Builds, ranks and truncates one tick's graph. Same input → same output, nodes in stable order. */
fun buildFlow(input: FlowInput, options: FlowOptions): FlowGraph {
    val o = options
    val maxNodes = clampMaxNodes(o.maxNodes)
    val nodes = LinkedHashMap<String, FlowNode>()
    val edges = LinkedHashMap<String, FlowEdge>()
    val ratesOff = input.ratesMode == "none"

    fun addEdge(from: String, to: String, kind: FlowEdgeKind, rate: Double, estimated: Boolean) {
        if (from == to || from !in nodes || to !in nodes) return
        val key = edgeKey(from, to, kind)
        val prev = edges[key]
        if (prev != null) { prev.rate += rate; if (estimated) prev.estimated = true; return }
        edges[key] = FlowEdge(from, to, rate, kind, if (estimated) true else null)
    }

    // Exchanges.
    val exchangeByKey = LinkedHashMap<String, FlowExchangeIn>()
    for (e in input.exchanges) {
        exchangeByKey[keyOf(e.vhost, e.name)] = e
        nodes[exchangeId(e.vhost, e.name)] = FlowNode(
            id = exchangeId(e.vhost, e.name), kind = "exchange", label = e.name.ifEmpty { DEFAULT_EXCHANGE_LABEL },
            sub = subLine(e.type, e.vhost, o.vhost), rateIn = e.rateIn, rateOut = e.rateOut, tone = "neutral", vhost = e.vhost, name = e.name
        )
    }
    fun ensureExchange(vhost: String, name: String): String {
        val id = exchangeId(vhost, name)
        if (id !in nodes) nodes[id] = FlowNode(id = id, kind = "exchange", label = name.ifEmpty { DEFAULT_EXCHANGE_LABEL }, sub = subLine("direct", vhost, o.vhost), rateIn = 0.0, rateOut = 0.0, tone = "neutral", vhost = vhost, name = name)
        return id
    }

    // Queues (dead-letter targets are DLQs whatever their names).
    val dlqPattern = safeRegExp(o.dlqPattern)
    val queueByKey = LinkedHashMap<String, FlowQueueIn>()
    for (q in input.queues) queueByKey[keyOf(q.vhost, q.name)] = q
    val dlqKeys = HashSet<String>()
    val directDlTargets = HashSet<String>() // queues the default exchange dead-letters into
    val dlxKeys = HashSet<String>() // exchanges some queue dead-letters into
    for (q in input.queues) {
        val dlx = q.dlx ?: continue
        if (dlx == "" && q.dlxKey != null) { dlqKeys.add(keyOf(q.vhost, q.dlxKey)); directDlTargets.add(keyOf(q.vhost, q.dlxKey)) }
        if (dlx.isNotEmpty()) {
            dlxKeys.add(keyOf(q.vhost, dlx))
            val x = exchangeByKey[keyOf(q.vhost, dlx)]
            for (b in input.bindings) {
                if (b.vhost == q.vhost && b.source == dlx && b.destinationType == "queue" && bindingMatches(x?.type ?: "direct", b.routingKey, q.dlxKey)) dlqKeys.add(keyOf(b.vhost, b.destination))
            }
        }
    }
    for (q in input.queues) {
        val isDlq = keyOf(q.vhost, q.name) in dlqKeys || (dlqPattern?.containsMatchIn(q.name) ?: false)
        nodes[queueId(q.vhost, q.name)] = FlowNode(
            id = queueId(q.vhost, q.name), kind = "queue", label = q.name, sub = if (o.vhost == null && q.vhost != "/") q.vhost else null,
            depth = q.messages, rateIn = q.publishRate, rateOut = q.deliverRate, tone = queueTone(q, isDlq, o), consumers = q.consumers,
            dlq = if (isDlq) true else null, vhost = q.vhost, name = q.name
        )
    }

    // Producers: channels that publish, grouped by app across their connections.
    val appOf = input.connections.associate { it.name to it.app.ifEmpty { it.name } }
    fun app(connection: String): String = appOf[connection]?.ifEmpty { null } ?: connection.ifEmpty { "unknown" }
    val producerConns = LinkedHashMap<String, MutableSet<String>>()
    fun ensureProducer(connection: String): String {
        val a = app(connection)
        val id = producerId(a)
        if (id !in nodes) nodes[id] = FlowNode(id = id, kind = "producer", label = a, rateIn = 0.0, rateOut = 0.0, tone = "neutral", consumers = 0.0)
        val set = producerConns.getOrPut(id) { LinkedHashSet() }
        if (connection.isNotEmpty()) set.add(connection)
        return id
    }
    fun addRateOut(id: String, rate: Double) { val n = nodes.getValue(id); n.rateOut = (n.rateOut ?: 0.0) + rate }
    // Publish rate left to attribute, per producer and vhost.
    val unattributed = LinkedHashMap<String, LinkedHashMap<String, Double>>()
    for (ch in input.channels) {
        if (ch.publishRate <= 0) continue
        val id = ensureProducer(ch.connection)
        addRateOut(id, ch.publishRate)
        val byVhost = unattributed.getOrPut(id) { LinkedHashMap() }
        byVhost[ch.vhost] = (byVhost[ch.vhost] ?: 0.0) + ch.publishRate
    }

    // Exact edges from exchange details.
    var exact = false
    val exactOut = HashSet<String>() // exchange keys whose outgoing list is used
    val exactIn = HashMap<String, Double>() // exchange key → publish rate attributed exactly
    for (d in input.details) {
        val xKey = keyOf(d.vhost, d.exchange)
        val xId = ensureExchange(d.vhost, d.exchange)
        if (d.incoming.isNotEmpty()) {
            exact = true
            for (i in d.incoming) {
                val pId = ensureProducer(i.connection)
                addEdge(pId, xId, "publish", i.rate, false)
                exactIn[xKey] = (exactIn[xKey] ?: 0.0) + i.rate
                val byVhost = unattributed[pId]
                if (byVhost != null) byVhost[d.vhost] = max(0.0, (byVhost[d.vhost] ?: 0.0) - i.rate)
                if (input.channels.none { it.name == i.channel && it.publishRate > 0 }) addRateOut(pId, i.rate)
            }
        }
        if (d.outgoing.isNotEmpty()) {
            exact = true
            exactOut.add(xKey)
            for (out in d.outgoing) {
                val qId = queueId(out.vhost, out.queue)
                if (qId in nodes) addEdge(xId, qId, "route", out.rate, false)
            }
        }
    }

    // Estimated publish edges: what is left of each producer's rate, shared by the vhost's exchanges
    // in proportion to the publish rate their details did not explain.
    fun unexplained(e: FlowExchangeIn) = e.rateIn - (exactIn[keyOf(e.vhost, e.name)] ?: 0.0)
    for ((pId, byVhost) in unattributed) {
        for ((vhost, left) in byVhost) {
            if (left <= 0.0001) continue
            val open = input.exchanges.filter { it.vhost == vhost && unexplained(it) > 0.0001 }
            // Dead-letter exchanges get their messages from queues, not producers, unless nothing else is busy.
            val published = open.filter { keyOf(it.vhost, it.name) !in dlxKeys }
            val targets = published.ifEmpty { open }
            val weight = targets.sumOf { unexplained(it) }
            for (e in targets) addEdge(pId, exchangeId(e.vhost, e.name), "publish", left * unexplained(e) / weight, true)
        }
    }

    // Route edges from bindings. A queue's publish rate is shared by its active sources; a queue that
    // takes messages with no active binding got them from the default exchange (or a sender that
    // publishes straight to it). Bindings of exchanges with exact outgoing lists keep zero-rate
    // structure only.
    val incomingByQueue = LinkedHashMap<String, MutableList<FlowBindingIn>>()
    for (b in input.bindings) {
        if (b.destinationType != "queue" || b.source.isEmpty()) continue
        incomingByQueue.getOrPut(keyOf(b.vhost, b.destination)) { mutableListOf() }.add(b)
    }
    val exactIntoQueue = LinkedHashMap<String, Double>()
    for (e in edges.values) if (e.kind == "route") exactIntoQueue[e.to] = (exactIntoQueue[e.to] ?: 0.0) + e.rate
    for (q in input.queues) {
        val qKey = keyOf(q.vhost, q.name)
        val qId = queueId(q.vhost, q.name)
        val sources = incomingByQueue[qKey] ?: emptyList()
        val left = max(0.0, q.publishRate - (exactIntoQueue[qId] ?: 0.0))
        val active = sources.filter { keyOf(it.vhost, it.source) !in exactOut && (exchangeByKey[keyOf(it.vhost, it.source)]?.rateOut ?: 0.0) > 0 }
        for (b in sources) {
            val xId = ensureExchange(b.vhost, b.source)
            if (keyOf(b.vhost, b.source) in exactOut) { addEdge(xId, qId, "route", 0.0, false); continue }
            val share = if (active.any { it === b } && left > 0) left / active.size else 0.0
            addEdge(xId, qId, "route", share, share > 0)
        }
        val defaultExact = keyOf(q.vhost, "") in exactOut
        if (left > 0.0001 && active.isEmpty() && !defaultExact && qKey !in directDlTargets && qId !in exactIntoQueue) addEdge(ensureExchange(q.vhost, ""), qId, "route", left, true)
    }
    // Exchange-to-exchange bindings: the destination's publish rate shared by its active sources.
    val e2e = input.bindings.filter { it.destinationType == "exchange" && it.source.isNotEmpty() }
    for (b in e2e) {
        val dest = exchangeByKey[keyOf(b.vhost, b.destination)]
        val peers = e2e.filter { p -> p.vhost == b.vhost && p.destination == b.destination && (exchangeByKey[keyOf(p.vhost, p.source)]?.rateOut ?: 0.0) > 0 }
        val active = peers.any { it === b }
        val rate = if (active && dest != null) dest.rateIn / peers.size else 0.0
        addEdge(ensureExchange(b.vhost, b.source), ensureExchange(b.vhost, b.destination), "route", rate, rate > 0)
    }

    // Deliver edges: each queue's deliver rate shared by its consumers, grouped by app.
    val consumerConns = LinkedHashMap<String, MutableSet<String>>()
    val perQueue = LinkedHashMap<String, LinkedHashMap<String, Int>>()
    for (c in input.consumers) {
        val qKey = keyOf(c.vhost, c.queue)
        if (qKey !in queueByKey) continue
        val a = app(c.connection)
        val id = consumerId(a)
        if (id !in nodes) nodes[id] = FlowNode(id = id, kind = "consumer", label = a, rateIn = 0.0, rateOut = 0.0, tone = "neutral", consumers = 0.0)
        val set = consumerConns.getOrPut(id) { LinkedHashSet() }
        if (c.connection.isNotEmpty()) set.add(c.connection)
        val groups = perQueue.getOrPut(qKey) { LinkedHashMap() }
        groups[id] = (groups[id] ?: 0) + 1
    }
    for ((qKey, groups) in perQueue) {
        val q = queueByKey.getValue(qKey)
        val total = groups.values.sum()
        for ((cId, count) in groups) {
            val rate = q.deliverRate * count / total
            addEdge(queueId(q.vhost, q.name), cId, "deliver", rate, groups.size > 1 && rate > 0)
            addRateOut(cId, rate)
        }
    }

    // Dead-letter edges: queue → DLX → DLQ, or queue → DLQ straight through the default exchange.
    // Rates: the DLQ's publish rate shared by the queues that dead-letter into it.
    val dlSources = LinkedHashMap<String, MutableList<String>>() // DLQ id or DLX id → source queue ids
    val dlxTargets = LinkedHashMap<String, MutableSet<String>>() // DLX id → DLQ ids its dead letters reach
    for (q in input.queues) {
        val dlx = q.dlx ?: continue
        val from = queueId(q.vhost, q.name)
        if (dlx == "") {
            if (q.dlxKey == null || q.dlxKey == q.name) continue
            val to = queueId(q.vhost, q.dlxKey)
            if (to in nodes) dlSources.getOrPut(to) { mutableListOf() }.add(from)
            continue
        }
        val xId = ensureExchange(q.vhost, dlx)
        dlSources.getOrPut(xId) { mutableListOf() }.add(from)
        val x = exchangeByKey[keyOf(q.vhost, dlx)]
        val reach = dlxTargets.getOrPut(xId) { LinkedHashSet() }
        for (b in input.bindings) {
            if (b.vhost != q.vhost || b.source != dlx || b.destinationType != "queue") continue
            if (bindingMatches(x?.type ?: "direct", b.routingKey, q.dlxKey)) reach.add(queueId(b.vhost, b.destination))
        }
    }
    for ((target, sources) in dlSources) {
        val inflow = nodes[target]?.rateIn ?: 0.0
        for (s in sources) addEdge(s, target, "deadletter", inflow / sources.size, inflow > 0)
    }
    for ((xId, reach) in dlxTargets) {
        for (qId in reach) {
            val routed = edges[edgeKey(xId, qId, "route")]
            if (routed != null) { edges.remove(edgeKey(xId, qId, "route")); addEdge(xId, qId, "deadletter", routed.rate, routed.estimated == true) }
            else addEdge(xId, qId, "deadletter", nodes[qId]?.rateIn ?: 0.0, true)
        }
    }

    for ((id, set) in producerConns) nodes.getValue(id).consumers = set.size.toDouble()
    for ((id, set) in consumerConns) nodes.getValue(id).consumers = set.size.toDouble()
    for (n in nodes.values) {
        val count = n.consumers ?: 0.0
        if ((n.kind == "producer" || n.kind == "consumer") && count > 1) n.sub = "${count.toInt()} connections"
    }

    // Idle system exchanges with no edge are noise: amq.* and the default exchange.
    val touched = HashSet<String>()
    for (e in edges.values) { touched.add(e.from); touched.add(e.to) }
    for (n in nodes.values.toList()) {
        if (n.kind == "exchange" && n.id !in touched && (n.rateIn ?: 0.0) == 0.0 && (n.name == "" || n.name?.startsWith("amq.") == true)) nodes.remove(n.id)
    }

    val allNodes = nodes.values.toList()
    val totals = FlowTotals(
        nodes = allNodes.size,
        publishRate = round(input.queues.sumOf { it.publishRate }),
        deliverRate = round(input.queues.sumOf { it.deliverRate })
    )
    val ranked = truncate(allNodes, edges.values.toList(), maxNodes, (o.previous ?: emptyList()).toSet(), o.groupBy ?: "prefix", o.expand ?: emptyList())

    val notice: String? = when {
        ratesOff -> "Message rates are off on this broker (management.rates_mode = none): showing bindings only."
        !exact && ranked.edges.any { it.estimated == true } -> "Rates per edge are estimated from bindings; set management.rates_mode = detailed for exact per-channel edges."
        (o.detailsSkipped ?: 0) > 0 -> "Exact rates for the $MAX_DETAILS busiest exchanges; ${o.detailsSkipped} more are estimated."
        else -> null
    }

    return FlowGraph(
        ts = o.now ?: System.currentTimeMillis(),
        vhost = o.vhost,
        nodes = ranked.nodes.map(::roundNode),
        edges = ranked.edges.map { it.copy(rate = round(it.rate)) },
        truncated = ranked.truncated,
        ratesMode = input.ratesMode,
        exact = exact,
        notice = notice,
        totals = totals,
        requests = o.requests ?: 0
    )
}

private fun subLine(type: String, vhost: String, scope: String?): String =
    if (scope == null && vhost != "/") "$type · $vhost" else type

private fun roundNode(n: FlowNode): FlowNode = n.copy(rateIn = n.rateIn?.let(::round), rateOut = n.rateOut?.let(::round))

// ---------------------------------------------------------------------------
// Ranking and truncation

/** A node's weight: its rates and the rates of its edges, a little for depth, a little for any edge. */
fun nodeScores(nodes: List<FlowNode>, edges: List<FlowEdge>): Map<String, Double> {
    val scores = LinkedHashMap<String, Double>()
    for (n in nodes) {
        val depth = n.depth ?: 0.0
        scores[n.id] = (n.rateIn ?: 0.0) + (n.rateOut ?: 0.0) + (if (depth != 0.0) 0.001 * log10(1 + depth) else 0.0)
    }
    for (e in edges) {
        for (id in listOf(e.from, e.to)) scores[id] = (scores[id] ?: 0.0) + e.rate + 1e-6
    }
    return scores
}

data class Truncated(val nodes: List<FlowNode>, val edges: List<FlowEdge>, val truncated: Boolean)

/**
 * Keeps at most `maxNodes` nodes: DLQs that hold messages always, then the busiest (last tick's
 * nodes count a quarter more, so the set does not flicker), at least the busiest node of each kind.
 * The rest of each kind collapses into one "+N more" node with their edges merged into it.
 * Nodes come out by kind, then id, with "+N more" last in its kind.
 */
fun truncate(nodes: List<FlowNode>, edges: List<FlowEdge>, maxNodes: Int, previous: Set<String> = emptySet(), groupBy: String = "prefix", expand: List<String> = emptyList()): Truncated {
    val nodeOrder = Comparator<FlowNode> { a, b ->
        val byKind = KIND_ORDER.indexOf(a.kind) - KIND_ORDER.indexOf(b.kind)
        if (byKind != 0) return@Comparator byKind
        val byMore = (if (a.id.startsWith("more:")) 1 else 0) - (if (b.id.startsWith("more:")) 1 else 0)
        if (byMore != 0) byMore else a.id.compareTo(b.id)
    }
    if (nodes.size <= maxNodes) return Truncated(nodes.map { it.copy() }.sortedWith(nodeOrder), sortEdges(edges.map { it.copy() }), false)

    val raw = nodeScores(nodes, edges)
    fun score(n: FlowNode): Double = (raw[n.id] ?: 0.0) * (if (n.id in previous) 1.25 else 1.0) + (if (n.id in previous) 1e-4 else 0.0)
    val byScore = Comparator<FlowNode> { a, b ->
        val d = score(b).compareTo(score(a))
        if (d != 0) d else a.id.compareTo(b.id)
    }
    val kinds = KIND_ORDER.filter { k -> nodes.any { it.kind == k } }
    // Leave room for one "+N more" per kind that overflows; assume every kind might.
    val budget = max(kinds.size, maxNodes - kinds.size)
    val kept = LinkedHashSet<String>()
    fun keep(n: FlowNode) { if (kept.size < budget) kept.add(n.id) }
    nodes.filter { it.dlq == true && (it.depth ?: 0.0) > 0 }
        .sortedWith { a, b -> val d = (b.depth ?: 0.0).compareTo(a.depth ?: 0.0); if (d != 0) d else a.id.compareTo(b.id) }
        .forEach(::keep)
    for (k in kinds) nodes.filter { it.kind == k }.sortedWith(byScore).firstOrNull()?.let(::keep)
    for (n in nodes.sortedWith(byScore)) { if (kept.size >= budget) break; keep(n) }

    val mapTo = HashMap<String, String>()
    val headers = mutableListOf<FlowNode>()
    val grouped = linkedMapOf<String, MutableList<FlowNode>>()
    val queues = nodes.filter { it.kind == "queue" }
    val queueBudget = queues.count { it.id in kept }
    val separator = Regex("[.:]")
    if (groupBy == "prefix" && queues.size > queueBudget) {
        for (n in queues) {
            val name = n.name ?: continue
            val sep = separator.find(name)?.range?.first ?: -1
            val vhost = n.vhost ?: continue
            if (sep <= 0) continue
            val prefix = name.substring(0, sep)
            grouped.getOrPut("g:${keyOf(vhost, prefix)}") { mutableListOf() }.add(n)
        }
        grouped.entries.removeAll { it.value.size < 2 }
    }
    if (grouped.isNotEmpty()) {
        fun loaded(n: FlowNode) = n.dlq == true && (n.depth ?: 0.0) > 0
        val tones = mapOf("neutral" to 0, "warning" to 1, "danger" to 2)
        fun depth(n: FlowNode) = n.depth ?: 0.0
        fun sum(members: List<FlowNode>, field: (FlowNode) -> Double?) = members.sumOf { field(it) ?: 0.0 }
        for (n in queues) kept.remove(n.id)
        for (n in queues.filter(::loaded)) kept.add(n.id)
        val groups = grouped.entries.sortedWith(compareByDescending<Map.Entry<String, MutableList<FlowNode>>> { sum(it.value, ::depth) }.thenBy { it.key })
        val chosen = groups.filter { it.value.any(::loaded) }.map { it.key }.toMutableSet()
        fun used() = chosen.size + queues.count { it.id in kept }
        for (g in groups) if (used() < queueBudget) chosen.add(g.key)
        for ((id, members) in groups) {
            if (id !in chosen) continue
            val name = members.first().name!!
            val prefix = name.substring(0, separator.find(name)!!.range.first)
            val want = when {
                "$id*" in expand -> members.size
                id in expand -> 4
                else -> 0
            }
            for (n in members.sortedWith(byScore).take(want)) kept.add(n.id)
            val tone = members.map { it.tone ?: "neutral" }.maxByOrNull { tones.getValue(it) } ?: "neutral"
            headers.add(FlowNode(
                id = id, kind = "queue", label = "$prefix.*", sub = "${members.size} queues",
                vhost = members.first().vhost, depth = sum(members, ::depth),
                rateIn = sum(members) { it.rateIn }, rateOut = sum(members) { it.rateOut },
                consumers = sum(members) { it.consumers }, tone = tone, dlq = members.any(::loaded),
                group = FlowGroup(prefix, members.size, members.sortedWith(compareByDescending<FlowNode>(::depth).thenBy { it.name }).map {
                    FlowGroupMember(it.id, it.name!!, depth(it), it.dlq == true, it.tone ?: "neutral", it.id in kept)
                })
            ))
            for (n in members) if (n.id !in kept) mapTo[n.id] = id
        }
        val groupedIds = groups.flatMap { it.value.map { n -> n.id } }.toSet()
        for (n in queues.filter { it.id !in groupedIds }.sortedWith(byScore)) if (used() < queueBudget) kept.add(n.id)
        headers.sortWith(compareByDescending<FlowNode> { tones.getValue(it.tone!!) }
            .thenByDescending { depth(it) * if (it.id in previous) 1.25 else 1.0 }
            .thenBy { it.id })
    }
    val out = nodes.filter { it.id in kept }.map { it.copy() }.toMutableList()
    for (h in headers) for (n in out) {
        if (h.group!!.members.any { it.id == n.id }) n.groupId = h.id
    }
    for (k in kinds) {
        val rest = nodes.filter { it.kind == k && it.id !in kept && it.id !in mapTo }
        if (rest.isEmpty()) continue
        val id = moreId(k)
        fun sum(f: (FlowNode) -> Double?) = rest.sumOf { f(it) ?: 0.0 }
        out.add(FlowNode(
            id = id, kind = k, label = "+${rest.size} more", sub = plural(rest.size, k), more = rest.size, tone = "neutral",
            rateIn = sum { it.rateIn }, rateOut = sum { it.rateOut },
            depth = if (k == "queue") sum { it.depth } else null, consumers = if (k == "queue") sum { it.consumers } else null
        ))
        for (n in rest) mapTo[n.id] = id
    }
    val merged = LinkedHashMap<String, FlowEdge>()
    for (e in edges) {
        val from = mapTo[e.from] ?: e.from
        val to = mapTo[e.to] ?: e.to
        if (from == to) continue
        val key = edgeKey(from, to, e.kind)
        val prev = merged[key]
        if (prev != null) { prev.rate += e.rate; if (e.estimated == true) prev.estimated = true }
        else merged[key] = e.copy(from = from, to = to)
    }
    val sorted = out.sortedWith(nodeOrder)
    if (headers.isNotEmpty()) {
        val queueRows = headers.flatMap { h -> listOf(h) + sorted.filter { it.groupId == h.id } }
        val plain = sorted.filter { it.groupId == null }.toMutableList()
        val insert = plain.indexOfFirst { KIND_ORDER.indexOf(it.kind) >= KIND_ORDER.indexOf("queue") }
        plain.addAll(if (insert < 0) plain.size else insert, queueRows)
        return Truncated(plain, sortEdges(merged.values.toList()), true)
    }
    return Truncated(sorted, sortEdges(merged.values.toList()), true)
}

private fun sortEdges(edges: List<FlowEdge>): List<FlowEdge> = edges.sortedBy { edgeKey(it.from, it.to, it.kind) }

private fun plural(n: Int, kind: FlowNodeKind): String {
    val word = when (kind) { "producer" -> "producer"; "exchange" -> "exchange"; "queue" -> "queue"; else -> "consumer" }
    return "$n $word${if (n == 1) "" else "s"}"
}

/** What "Tap messages" opens for a node or an edge. */
data class FlowTapTarget(val vhost: String, val exchange: String? = null, val queue: String? = null)

/** What "Tap messages" opens for a node; null when there is nothing to tap. */
fun tapTargetOfNode(nodes: List<FlowNode>, nodeId: String): FlowTapTarget? {
    val n = nodes.firstOrNull { it.id == nodeId } ?: return null
    val vhost = n.vhost
    if (n.more != null || vhost == null || n.name == null) return null
    if (n.kind == "exchange") return FlowTapTarget(vhost, exchange = n.name)
    if (n.kind == "queue") return FlowTapTarget(vhost, queue = n.name)
    return null
}

/** What "Tap messages" opens for an edge; null when there is nothing to tap. */
fun tapTargetOfEdge(nodes: List<FlowNode>, edge: FlowEdge): FlowTapTarget? {
    val from = nodes.firstOrNull { it.id == edge.from }
    val to = nodes.firstOrNull { it.id == edge.to }
    if (from == null || to == null || from.more != null || to.more != null || from.group != null || to.group != null) return null
    val fv = from.vhost
    val tv = to.vhost
    if (edge.kind == "deadletter" && to.kind == "queue" && tv != null) return FlowTapTarget(tv, queue = to.name)
    if (from.kind == "exchange" && to.kind == "queue" && fv != null) return FlowTapTarget(fv, exchange = from.name, queue = to.name)
    if (from.kind == "exchange" && to.kind == "exchange" && fv != null) return FlowTapTarget(fv, exchange = from.name)
    if (to.kind == "exchange" && tv != null) return FlowTapTarget(tv, exchange = to.name)
    if (from.kind == "queue" && fv != null) return FlowTapTarget(fv, queue = from.name)
    if (to.kind == "queue" && tv != null) return FlowTapTarget(tv, queue = to.name)
    return null
}

// ---------------------------------------------------------------------------
// Wire encoding

/**
 * Numbers as JSON.stringify writes them: integral doubles become integers (40 rather than 40.0),
 * so the panel and MCP clients get the same JSON the TS worker sent.
 */
fun jsNumbers(element: JsonElement): JsonElement = when (element) {
    is JsonObject -> JsonObject(element.mapValues { jsNumbers(it.value) })
    is JsonArray -> JsonArray(element.map(::jsNumbers))
    is JsonPrimitive -> {
        val d = if (element.content.contains('.') || element.content.contains('E')) finiteNumber(element) else null
        if (d != null && d == floor(d) && abs(d) < 9.007199254740992E15) JsonPrimitive(d.toLong()) else element
    }
}

/** The `rmq.flow` answer: `vhost` is always present (null = every vhost), as in the TS shape. */
fun encodeFlowGraph(graph: FlowGraph): JsonElement {
    val encoded = RmqJson.encodeToJsonElement(FlowGraph.serializer(), graph).jsonObject
    val withVhost = if ("vhost" in encoded) encoded else JsonObject(encoded + ("vhost" to JsonNull))
    return jsNumbers(withVhost)
}
