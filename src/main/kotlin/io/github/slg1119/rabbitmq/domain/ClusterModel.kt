package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*
import kotlin.math.roundToInt

/** Aggregate cluster health, independent of the polling filters. */
fun clusterView(nodes: JsonArray, queues: JsonArray): JsonObject {
    fun JsonObject.str(key: String) = (get(key) as? JsonPrimitive)?.takeIf { it.isString }?.content
    fun JsonObject.num(key: String): Number =
        (get(key) as? JsonPrimitive)?.takeUnless { it.isString }?.let { it.longOrNull ?: it.doubleOrNull?.takeIf(Double::isFinite) } ?: 0
    fun JsonObject.names(key: String) = (get(key) as? JsonArray).orEmpty()
        .mapNotNull { (it as? JsonPrimitive)?.takeIf { p -> p.isString && p.content.isNotEmpty() }?.content }
        .distinct().sorted()
    fun strings(list: List<String>) = JsonArray(list.map(::JsonPrimitive))
    val rows = nodes.map { it as? JsonObject ?: buildJsonObject {} }
    val warnings = mutableListOf<String>()
    val leaderCounts = mutableMapOf<String, Int>()
    val classicCounts = mutableMapOf<String, Int>()
    val replicaCounts = mutableMapOf<String, Int>()
    val under = mutableListOf<JsonObject>()
    val missing = mutableListOf<JsonObject>()
    var total = 0
    for (item in queues) {
        val q = item as? JsonObject ?: continue
        if (q.str("type") == "classic") q.str("node")?.let { classicCounts.merge(it, 1, Int::plus) }
        if (q.str("type") != "quorum") continue
        total++
        val members = q.names("members")
        val online = q.names("online")
        val row = buildJsonObject {
            put("queue", q.str("name") ?: "")
            put("vhost", q.str("vhost") ?: "/")
            put("members", strings(members)); put("online", strings(online))
        }
        if (q["members"] is JsonArray && q["online"] is JsonArray && members.any { it !in online }) under.add(row)
        val leader = q.str("leader")
        for (member in members) if (member != leader) replicaCounts.merge(member, 1, Int::plus)
        if (!leader.isNullOrEmpty()) leaderCounts.merge(leader, 1, Int::plus)
        else if ("leader" in q || q["members"] is JsonArray || q["online"] is JsonArray) missing.add(row)
    }
    val mapped = rows.map { n ->
        val name = n.str("name") ?: "unknown"
        val partitions = n.names("partitions")
        val running = n["running"] != JsonPrimitive(false)
        val memory = n["mem_alarm"] == JsonPrimitive(true)
        val disk = n["disk_free_alarm"] == JsonPrimitive(true)
        if (!running) warnings.add("$name is not running")
        if (memory) warnings.add("Memory alarm on $name")
        if (disk) warnings.add("Disk alarm on $name")
        if (partitions.isNotEmpty()) warnings.add("$name reports a network partition with ${partitions.joinToString(", ")}")
        buildJsonObject {
            put("name", name); put("running", running)
            for ((raw, display) in mapOf("mem_used" to "memUsed", "mem_limit" to "memLimit", "disk_free" to "diskFree",
                "disk_free_limit" to "diskLimit", "fd_used" to "fdUsed", "fd_total" to "fdTotal",
                "sockets_used" to "socketsUsed", "sockets_total" to "socketsTotal", "proc_used" to "procUsed", "proc_total" to "procTotal",
                "uptime" to "uptimeMs")) put(display, JsonPrimitive(n.num(raw)))
            put("memAlarm", memory); put("diskAlarm", disk); put("partitions", strings(partitions))
            put("leaders", leaderCounts[name] ?: 0); put("replicas", replicaCounts[name] ?: 0); put("classicQueues", classicCounts[name] ?: 0)
        }
    }
    fun warning(count: Int, suffix: String) {
        if (count > 0) warnings.add("$count quorum queue${if (count == 1) " has" else "s have"} $suffix")
    }
    warning(under.size, "members offline"); warning(missing.size, "no leader")
    val leaders = leaderCounts.values.sum()
    val heavy = if (total >= 3 && rows.size >= 2 && leaders > 0) mapped.firstOrNull {
        it.getValue("leaders").jsonPrimitive.int.toDouble() / leaders > .6
    } else null
    val imbalance = buildJsonObject {
        put("kind", if (heavy == null) "none" else "leaders")
        if (heavy != null) {
            val count = heavy.getValue("leaders").jsonPrimitive.int
            val detail = "${heavy.getValue("name").jsonPrimitive.content} holds $count of $leaders quorum leaders (${(count * 100.0 / leaders).roundToInt()}%)"
            put("detail", detail); warnings.add(detail)
        }
    }
    return buildJsonObject {
        put("nodes", JsonArray(mapped))
        putJsonObject("quorum") { put("total", total); put("underReplicated", JsonArray(under)); put("leaderless", JsonArray(missing)) }
        put("imbalance", imbalance); put("warnings", strings(warnings))
    }
}
