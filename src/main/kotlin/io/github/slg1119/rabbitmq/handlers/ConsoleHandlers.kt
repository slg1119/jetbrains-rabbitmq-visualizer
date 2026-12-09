package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.SqsBroker
import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.domain.*
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

object ConsoleHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        val client = service.client
        service.registry.handle("rmq.list") { input ->
            val kind = text(consoleObject(input)["kind"], "kind")
            val (c,p,_,provider) = service.connection()
            val rows = read("List") {
                when(kind) {
                    "connections" -> {
                        requireCapability(provider, { it.connections }, "Connections")
                        client.listConnections(c,p).map { connectionRow(consoleObject(it)) }
                    }
                    "channels" -> {
                        requireCapability(provider, { it.connections }, "Connections")
                        client.listChannels(c,p).map { channelRow(consoleObject(it)) }
                    }
                    "exchanges" -> {
                        requireCapability(provider, { it.exchanges }, "Exchanges")
                        client.listExchanges(c,p).map { exchangeRow(consoleObject(it)) }
                    }
                    "vhosts" -> {
                        requireCapability(provider, { it.topology }, "Topology")
                        client.listVhosts(c,p).map { vhostRow(consoleObject(it)) }
                    }
                    else -> throw failure("invalid_params", "Unknown list kind.")
                }
            }
            buildJsonObject { put("kind",kind); put("rows",JsonArray(rows)) }
        }
        service.registry.handle("rmq.queue") { input ->
            val r = consoleObject(input)
            val provider = service.connection().provider
            val vhost = text(r["vhost"], "vhost", allowEmpty = provider is SqsBroker)
            val name = text(r["name"], "name")
            read("Queue") { provider.queueDetail(vhost, name) }
        }
        service.registry.handle("rmq.exchange") { input ->
            val r = consoleObject(input)
            val vhost = text(r["vhost"],"vhost")
            val name = text(r["name"],"name",true)
            val (c,p,_,provider) = service.connection()
            requireCapability(provider, { it.exchanges }, "Exchanges")
            read("Exchange") { coroutineScope {
                val row = async { client.getExchange(c,p,vhost,name) }
                val bindings = async { client.listExchangeBindings(c,p,vhost,name) }
                exchangeDetail(consoleObject(row.await()),bindings.await())
            } }
        }
        service.registry.handle("rmq.topology") { input ->
            val asked = consoleObject(input)["vhost"]
            val vhostInput = if (asked == null) "" else text(asked,"vhost",true)
            val (c,p,_,provider) = service.connection()
            requireCapability(provider, { it.topology }, "Topology")
            val vhost = vhostInput.ifEmpty { c.vhost }.ifEmpty { null }
            read("Topology") { coroutineScope {
                val xs = async { client.listTopologyExchanges(c,p,vhost) }
                val bs = async { client.listBindings(c,p,vhost) }
                val qs = async { client.listTopologyQueues(c,p,vhost) }
                normalizeTopology(xs.await(),bs.await(),qs.await(),vhost,System.currentTimeMillis())
            } }
        }
        service.registry.handle("rmq.mcpStatus") { io.github.slg1119.rabbitmq.mcp.mcpStatus(service) }
        service.registry.handle("rmq.admin") { input ->
            val section = consoleString(consoleObject(input)["section"])
            val sections = listOf("vhosts","users","permissions","policies","featureFlags","node")
            if (section !in sections) throw failure("invalid_params","section must be one of ${sections.joinToString(", ")}.")
            val (c,p,_,provider) = service.connection()
            requireCapability(provider, { it.admin }, "Admin")
            try {
                val rows = when(section) {
                    "vhosts" -> client.listAdminVhosts(c,p).map { adminVhost(consoleObject(it)) }
                    "users" -> client.listUsers(c,p).map { userRow(consoleObject(it)) }
                    "permissions" -> client.listPermissions(c,p).map { permissionRow(consoleObject(it)) }
                    "policies" -> client.listPolicies(c,p).map { policyRow(consoleObject(it)) }
                    "featureFlags" -> client.listFeatureFlags(c,p).map { featureFlagRow(consoleObject(it)) }
                    else -> null
                }
                if (rows != null) buildJsonObject {
                    put("section",section)
                    val comparator = when(section) {
                        "permissions" -> compareBy<JsonObject>({ consoleString(it["user"]) }, { consoleString(it["vhost"]) })
                        "policies" -> compareBy<JsonObject>({ consoleString(it["vhost"]) }, { consoleString(it["name"]) })
                        else -> compareBy { consoleString(it["name"]) }
                    }
                    put("rows",JsonArray(rows.sortedWith(comparator)))
                } else coroutineScope {
                    val overview = async { client.getOverviewInfo(c,p) }
                    val nodes = async { client.listNodeInfo(c,p) }
                    nodeInfo(consoleObject(overview.await()), nodes.await())
                }
            } catch(e: CancellationException) { throw e }
            catch(e: ApiError) {
                if (e.status != 401 && e.status != 403) throw mapError("Admin",e)
                buildJsonObject { put("section",section); put("rows",JsonArray(emptyList())); put("denied",e.message.orEmpty()) }
            }
        }
    }

    private suspend fun <T> read(action: String, block: suspend () -> T): T =
        try { block() } catch(e: CancellationException) { throw e } catch(e: Exception) { throw mapError(action,e) }
}

private fun JsonObject.s(key: String) = consoleString(this[key])
private fun JsonObjectBuilder.strings(r: JsonObject,vararg keys: String) = keys.forEach { put(it,r.s(it)) }
fun compactJson(value: JsonElement?, max: Int = 500): String {
    val text = (value?.takeUnless { it == JsonNull } ?: JsonObject(emptyMap())).toString()
    return if (text.length > max) text.take((max-1).coerceAtLeast(0)) + "…" else text
}
fun formatUptime(ms: Double): String {
    if (!(ms > 0)) return "—"
    val m = (ms/60_000).toLong(); val d = m/1440; val h = m%1440/60
    return listOf(if(d>0) "${d}d" else "",if(d>0 || h>0) "${h}h" else "", "${m%60}m").filter { it.isNotEmpty() }.joinToString(" ")
}
fun adminVhost(r: JsonObject) = buildJsonObject {
    vhostRow(r).forEach { (k,v) -> put(k,v) }
    put("tracing",consoleBool(r["tracing"]))
    put("defaultQueueType",r.s("default_queue_type").ifEmpty { consoleObject(r["metadata"]).s("default_queue_type") }.ifEmpty { "classic" })
}
fun userRow(r: JsonObject) = buildJsonObject {
    put("name",r.s("name"))
    val tags = r["tags"]
    put("tags",(if(tags is JsonArray) tags.mapNotNull { (it as? JsonPrimitive)?.takeIf { v -> v.isString }?.content }.joinToString(", ") else consoleString(tags)).ifEmpty { "(none)" })
}
fun permissionRow(r: JsonObject) = buildJsonObject { strings(r,"user","vhost","configure","write","read") }
fun policyRow(r: JsonObject) = buildJsonObject {
    strings(r,"name","vhost","pattern"); put("applyTo",r.s("apply-to").ifEmpty { "all" })
    put("priority",consoleNumber(r["priority"])); put("definition",compactJson(r["definition"]))
}
fun featureFlagRow(r: JsonObject) = buildJsonObject { strings(r,"name","state","stability"); put("description",r.s("desc")) }
private fun nodeInfo(o: JsonObject,nodes: JsonArray): JsonObject {
    val ns = nodes.map(::consoleObject)
    val node = ns.find { it.s("name") == o.s("node") } ?: ns.firstOrNull() ?: JsonObject(emptyMap())
    val versions = consoleArray(node["applications"]).map(::consoleObject).associate { it.s("name") to it.s("version") }
    val plugins = consoleArray(node["enabled_plugins"]).mapNotNull { (it as? JsonPrimitive)?.takeIf { v -> v.isString }?.content }.sorted()
    val info = listOf(
        "Cluster" to o.s("cluster_name"), "Node" to node.s("name").ifEmpty { o.s("node") },
        "RabbitMQ" to node.s("rabbitmq_version").ifEmpty { o.s("rabbitmq_version") },
        "Erlang" to node.s("erlang_version").ifEmpty { o.s("erlang_version") },
        "Management" to o.s("management_version"), "Uptime" to formatUptime(consoleNumber(node["uptime"]).double),
        "Running" to when(node["running"]) { JsonPrimitive(true) -> "yes"; JsonPrimitive(false) -> "no"; else -> "" },
        "Nodes in cluster" to if(nodes.isEmpty()) "" else nodes.size.toString()
    ).filter { it.second.isNotEmpty() }
    return buildJsonObject {
        put("section","node")
        put("info",JsonArray(info.map { (label,value) -> buildJsonObject { put("label",label); put("value",value) } }))
        put("rows",JsonArray(plugins.map { name -> buildJsonObject { put("name",name); put("version",versions[name].orEmpty()) } }))
    }
}
