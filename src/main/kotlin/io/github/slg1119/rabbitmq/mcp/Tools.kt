package io.github.slg1119.rabbitmq.mcp

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.time.Instant
import kotlin.math.round

private fun JsonObject.string(key: String): String? {
    val value = this[key] ?: return null
    if (value == JsonNull) return null
    require(value is JsonPrimitive && value.isString) { "$key must be a string." }
    return value.content
}
private fun JsonObject.required(key: String) = string(key)?.takeIf { it.isNotBlank() } ?: error("$key is required (a non-empty string).")
private fun JsonObject.bool(key: String, default: Boolean): Boolean {
    val value = this[key] ?: return default
    if (value == JsonNull) return default
    require(value is JsonPrimitive && !value.isString && value.booleanOrNull != null) { "$key must be true or false." }
    return value.boolean
}
private fun JsonObject.number(key: String, default: Int, max: Int): Int {
    val value = this[key] ?: return default
    if (value == JsonNull) return default
    val n = (value as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
    require(n != null && n in 1.0..max.toDouble() && n == n.toInt().toDouble()) { "$key must be a whole number from 1 to $max." }
    return n.toInt()
}
private fun JsonObject.vhost(config: Config) = string("vhost").orEmpty().ifEmpty { config.vhost.ifEmpty { "/" } }
private fun QueueRow.summary() = buildJsonObject {
    put("vhost", vhost); put("name", name); put("messages", messages); put("ready", ready); put("unacked", unacked)
    put("consumers", consumers); put("state", state); put("publishRate", round(publishRate * 100) / 100); put("deliverRate", round(deliverRate * 100) / 100)
    if (isDlq) put("isDlq", true)
}
private fun schema(key: String, type: String, tool: String) = buildJsonObject {
    if (tool == "redrive_dlq" && key == "count") {
        putJsonArray("oneOf") {
            add(buildJsonObject { put("type","integer"); put("minimum",1); put("maximum",10000) })
            add(buildJsonObject { put("type","string"); put("enum",JsonArray(listOf(JsonPrimitive("all")))) })
        }
        put("default","all")
    } else {
        put("type", type)
        if (tool == "dlq_summary") when(key) {
            "vhost" -> put("description", "Virtual host. Defaults to the plugin's vhost setting, else \"/\".")
            "queue" -> put("description", "Dead-letter queue name.")
        }
        if(key == "headers") putJsonObject("additionalProperties") { put("type",JsonArray(listOf("string","number","boolean").map { JsonPrimitive(it) })) }
        if(key == "properties") {
            putJsonObject("properties") { PROPERTY_KEYS.filter { it != "content_type" }.forEach { k -> putJsonObject(k) { put("type",if(k == "priority") "integer" else "string") } } }
            put("additionalProperties",false)
        }
        val limits = when(key) {
            "count" -> 50 to 5
            "limit" -> 500 to 50
            "seconds" -> 30 to 10
            "max_messages" -> MAX_TAP_POLL to 50
            else -> null
        }
        if(limits != null) { put("minimum",1); put("maximum",limits.first); put("default",limits.second) }
        if(key in setOf("persistent","strip_x_death","nonEmptyOnly")) put("default",key != "nonEmptyOnly")
    }
}
private fun tool(name: String, description: String, fields: Map<String, String> = emptyMap(), required: List<String> = emptyList(), read: Boolean = true, destructive: Boolean = false, run: suspend (JsonObject) -> JsonElement) =
    McpTool(buildJsonObject {
        put("name", "rabbitmq_$name"); put("title", when(name) {
            "overview" -> "RabbitMQ overview"; "list_queues" -> "List RabbitMQ queues"
            "get_queue" -> "Get a RabbitMQ queue"; "peek_messages" -> "Peek at RabbitMQ messages"
            "publish" -> "Publish a RabbitMQ message"; "redrive_dlq" -> "Redrive a dead-letter queue"
            "cluster" -> "RabbitMQ cluster health"
            "dlq_summary" -> "Summarize dead-letter messages"
            else -> "Watch RabbitMQ messages live"
        }); put("description", description)
        putJsonObject("inputSchema") {
            put("type", "object"); putJsonObject("properties") { fields.forEach { (k,v) -> put(k, schema(k,v,name)) } }
            if (required.isNotEmpty()) put("required", JsonArray(required.map { JsonPrimitive(it) }))
            put("additionalProperties", false)
        }
        putJsonObject("annotations") { put("readOnlyHint", read); put("destructiveHint", destructive); put("idempotentHint", read); put("openWorldHint", false) }
    }, { args ->
        try { run(args) } catch(e: ApiError) {
            val hint = when(e.status) {
                404 -> "Not found (check the queue name and vhost)"
                403 -> "Permission denied for this RabbitMQ user"
                401 -> "Authentication failed (check the username and password in the plugin settings)"
                400 -> "Rejected by RabbitMQ"
                null -> "RabbitMQ is unreachable"
                else -> "RabbitMQ returned an error"
            }
            error("$hint. ${e.message}")
        }
    })

fun createTools(service: RabbitService): List<McpTool> {
    suspend fun guard(action: String) {
        if (service.connection().readOnly) throw failure("not_permitted", "$action is disabled: readOnly is on.")
        if (service.host.settings.get("mcpAllowWrites") != JsonPrimitive(true)) throw failure("not_permitted", "$action is disabled: mcpAllowWrites is off.")
    }
    return listOf(
        tool("cluster", "Read-only cluster health across virtual hosts: plain-English warnings, node resource usage and alarms, partitions, quorum queues with offline members or missing leaders, and leader imbalance.") {
            readCluster(service)
        },
        tool("dlq_summary", "Read-only summary of the latest x-death entries of up to 50 messages: reasons, source queues and exchanges, counts and timestamps. Reads with requeue (nothing intentionally removed; RabbitMQ may mark messages redelivered or reorder them). Refused when the plugin's readOnly setting is on.", mapOf("vhost" to "string", "queue" to "string"), listOf("queue"), false) { a ->
            val queue = a.required("queue")
            val vhost = a.vhost(service.connection().config)
            readDlqSummary(service, vhost, queue)
        },
        tool("overview", "Status snapshot of the watched RabbitMQ broker, including totals, alert reasons, nodes, DLQs and largest queues.") {
            val s = service.poll()
            require(s.status != "error") { "RabbitMQ is unreachable or refused the request: ${s.error}" }
            val c = service.connection().config
            val raw = RmqJson.encodeToJsonElement(Snapshot.serializer(), s).jsonObject
            buildJsonObject {
                listOf("status","url","cluster","version","level","reasons","objects","queueCount").forEach { k -> raw[k]?.let { put(k, it) } }
                put("fetchedAt", if (s.fetchedAt == 0L) JsonNull else JsonPrimitive(Instant.ofEpochMilli(s.fetchedAt).toString()))
                putJsonObject("filters") { put("vhost", c.vhost.ifEmpty { "(all)" }); put("queueRegex", if(c.queueFilter.isEmpty()) JsonNull else JsonPrimitive(c.queueFilter)); put("thresholdMetric", s.metric); put("warnAt", c.warnAt); put("dangerAt", c.dangerAt) }
                put("totals",RmqJson.encodeToJsonElement(Totals.serializer(),s.totals.copy(publishRate=round(s.totals.publishRate*100)/100,deliverRate=round(s.totals.deliverRate*100)/100)))
                put("nodes",JsonArray(s.nodes.map { n -> buildJsonObject {
                    put("name",n.name); put("running",n.running); put("memAlarm",n.memAlarm); put("diskAlarm",n.diskAlarm)
                    put("memUsedPct",if(n.memLimit == 0L) JsonNull else JsonPrimitive(round(n.memUsed.toDouble()/n.memLimit*100).toInt()))
                } }))
                fun QueueRow.brief() = buildJsonObject { put("vhost",vhost); put("name",name); put("messages",messages) }
                putJsonObject("dlq") { put("queues",s.dlq.queues); put("messages",s.dlq.messages); put("nonEmpty",JsonArray(s.queues.filter { it.isDlq && it.messages > 0 }.take(20).map { it.brief() })) }
                putJsonObject("stalled") { put("queues",s.stalled.queues); put("messages",s.stalled.messages); put("top",JsonArray(s.queues.filter { !it.isDlq && it.messages > 0 && it.consumers == 0L }.take(10).map { it.brief() })) }
                if(s.watched.isNotEmpty()) put("watched",JsonArray(s.watched.map { w -> buildJsonObject {
                    put("vhost",w.vhost); put("name",w.name); put("exists",w.row != null); put("value",w.value?.let { JsonPrimitive(it) } ?: JsonNull)
                    put("level",w.level); put("reasons",JsonArray(w.reasons.map { JsonPrimitive(it) })); put("consumers",w.row?.consumers?.let { JsonPrimitive(it) } ?: JsonNull)
                    put("warnAt",w.warnAt?.let { JsonPrimitive(it) } ?: JsonNull); put("dangerAt",w.dangerAt?.let { JsonPrimitive(it) } ?: JsonNull)
                } }))
                put("topQueues", JsonArray(s.queues.take(10).map { it.summary() }))
            }
        },
        tool("list_queues", "Lists queues largest first with message counts, consumers and rates.", mapOf("filter" to "string","vhost" to "string","nonEmptyOnly" to "boolean","limit" to "integer")) { a ->
            val c = service.connection()
            val vhost = a.string("vhost").orEmpty().ifEmpty { c.config.vhost }
            val filter = a.string("filter")?.takeIf { it.isNotEmpty() }?.let { try { Regex(it, RegexOption.IGNORE_CASE) } catch(e: IllegalArgumentException) { error("filter is not a valid regular expression: ${e.message}") } }
            val limit = a.number("limit", 50, 500)
            val nonEmpty = a.bool("nonEmptyOnly", false)
            val raw = service.client.listFlowQueues(c.config, c.password, vhost)
            val rows = buildRows(raw.map { RmqJson.decodeFromJsonElement(RawQueue.serializer(), it) }, c.config, false)
                .filter { (vhost.isEmpty() || it.vhost == vhost) && (filter == null || filter.containsMatchIn(it.name)) && (!nonEmpty || it.messages > 0) }
                .sortedWith(compareByDescending<QueueRow> { it.messages }.thenBy { it.vhost }.thenBy { it.name })
            buildJsonObject { put("vhost", vhost.ifEmpty { "(all)" }); put("matched", rows.size); put("returned", minOf(rows.size, limit)); put("truncated", rows.size > limit); put("queues", JsonArray(rows.take(limit).map { it.summary() })) }
        },
        tool("get_queue", "Details and bindings of one queue.", mapOf("vhost" to "string","name" to "string"), listOf("name")) { a ->
            val c = service.connection(); val v = a.vhost(c.config); val name = a.required("name")
            queueDetail(service.client.getQueue(c.config,c.password,v,name) as? JsonObject ?: buildJsonObject {}, service.client.listQueueBindings(c.config,c.password,v,name))
        },
        tool("peek_messages", "Reads up to 50 messages and requeues them; may mark redelivered and reorder.", mapOf("vhost" to "string","queue" to "string","count" to "integer"), listOf("queue"), false) { a ->
            val q = a.required("queue"); val count = a.number("count",5,50)
            service.mutate("Peek") { c ->
                val v = a.vhost(c.config)
                val raw = service.client.getMessages(c.config,c.password,v,q,count,true,GetMessagesOptions(truncate=4096))
                val answer = peekAnswer(raw,true)
                buildJsonObject {
                    put("vhost",v); put("queue",q); put("returned",raw.size); put("queueDepth",answer.getValue("remaining"))
                    put("messages", JsonArray(answer.getValue("messages").jsonArray.map { m ->
                        val o = m.jsonObject; val payload = o["payload"]!!.jsonPrimitive.content; val cut = if(o["encoding"] == JsonPrimitive("string")) truncateUtf8(payload,4096) else TruncatedText(payload,false)
                        JsonObject(o - "remaining" - "payloadTruncated" + mapOf("payload" to JsonPrimitive(cut.text),"truncated" to JsonPrimitive(cut.truncated || (o["bytes"]?.jsonPrimitive?.longOrNull ?: 0) > 4096)))
                    }))
                }
            }
        },
        tool("publish", "Publish one message; requires explicitly enabled MCP writes.", mapOf("vhost" to "string","queue" to "string","exchange" to "string","routing_key" to "string","payload" to "string","content_type" to "string","headers" to "object","properties" to "object","persistent" to "boolean"), listOf("payload"), false) { a ->
            guard("Publish")
            val q = a.string("queue"); val ex = a.string("exchange").orEmpty(); val key = a.string("routing_key").orEmpty()
            require(q == null || (q.isNotBlank() && ex.isEmpty() && key.isEmpty())) { "Give either queue, or exchange and routing_key, not both." }
            require(q != null || ex.isNotEmpty() || key.isNotEmpty()) { "Give a queue, or an exchange and routing_key." }
            val payload = a.string("payload") ?: error("payload is required (a string).")
            require(payload.toByteArray().size <= 512*1024) { "payload is over 512 KiB." }
            val v = a.vhost(service.connection().config); val routing = q ?: key; val exchange = if(ex == "amq.default") "" else ex
            val result = publishMessages(service, buildJsonObject {
                put("vhost",v); put("exchange",exchange); put("routingKey",routing); put("payload",payload); put("persistent",a.bool("persistent",true))
                a.string("content_type")?.let { put("contentType",it) }; listOf("headers","properties").forEach { k -> a[k]?.let { put(k,it) } }
            })
            val routed = result["routed"]?.jsonPrimitive?.intOrNull == 1
            buildJsonObject { put("routed",routed); put("vhost",v); put("exchange",exchange.ifEmpty { "(default)" }); put("routing_key",routing); if(!routed) put("warning","RabbitMQ did not route the message to any queue; it was dropped.") }
        },
        tool("redrive_dlq", "Move dead-letter messages to a target queue; requires explicitly enabled MCP writes.", mapOf("vhost" to "string","from" to "string","to" to "string","count" to "integer","strip_x_death" to "boolean"), listOf("from"), false, true) { a ->
            guard("Redrive")
            val from = a.required("from"); val v = a.vhost(service.connection().config)
            val to = a.string("to")?.takeIf { it.isNotBlank() } ?: redriveTargets(service,v,from)["suggested"]?.jsonPrimitive?.contentOrNull ?: error("No source queue detected; pass to.")
            val count = if(a["count"] == null || a["count"] == JsonNull || a["count"] == JsonPrimitive("all")) JsonPrimitive("all") else JsonPrimitive(a.number("count",1,10000))
            val result = redrive(service,buildJsonObject { put("vhost",v); put("from",from); put("to",to); put("count",count); put("stripXDeath",a.bool("strip_x_death",true)) })
            JsonObject(result + mapOf("vhost" to JsonPrimitive(v),"from" to JsonPrimitive(from),"to" to JsonPrimitive(to)))
        },
        tool("tap", "Temporarily copy messages from an exchange or queue bindings; requires explicitly enabled MCP writes.", mapOf("vhost" to "string","exchange" to "string","queue" to "string","routing_key" to "string","seconds" to "integer","max_messages" to "integer"), read=false) { a ->
            guard("Live tap")
            val ex = a.string("exchange"); val q = a.string("queue"); val routing = a.string("routing_key")
            require((ex == null) != (q == null)) { "Give either exchange or queue." }
            require(q == null || (q.isNotBlank() && routing == null)) { "routing_key applies to an exchange only." }
            val seconds = a.number("seconds",10,30); val max = a.number("max_messages",50,MAX_TAP_POLL)
            service.mutate("Live tap") { c ->
                val v = a.vhost(c.config); val engine = service.tapEngine
                val started = engine.start(TapTarget(v,ex,q,routing),clientApi(service.client,c.config,c.password))
                val got = mutableListOf<TapMessage>(); var dropped = 0L; var ended = false
                val deadline = System.nanoTime() + seconds*1_000_000_000L
                try {
                    do {
                        delay(minOf(1000L, maxOf(0L,(deadline-System.nanoTime())/1_000_000)))
                        val r = engine.poll(started.tapId,(max-got.size).toDouble())
                        got.addAll(r.messages); dropped += r.dropped; ended = !r.active
                    } while(!ended && got.size < max && System.nanoTime() < deadline)
                } finally { withContext(NonCancellable) { runCatching { engine.stop(started.tapId) } } }
                buildJsonObject {
                    put("vhost",v); if(ex != null) put("exchange",ex.ifEmpty { "(default)" }) else put("queue",q!!)
                    routing?.let { put("routing_key",it) }; put("tapQueue",started.queue); put("bindingsCopied",started.bindings); put("seconds",seconds); put("returned",got.size); put("dropped",dropped)
                    if(ended) put("warning","The temporary queue disappeared before the time was up.")
                    put("messages",JsonArray(got.take(max).map { m ->
                        val cut = if(m.payloadEncoding == "string") truncateUtf8(m.payload,4096) else TruncatedText(m.payload,false)
                        JsonObject(RmqJson.encodeToJsonElement(TapMessage.serializer(),m).jsonObject - "seq" - "ts" + mapOf("at" to JsonPrimitive(Instant.ofEpochMilli(m.ts).toString()), "payload" to JsonPrimitive(cut.text), "truncated" to JsonPrimitive(m.truncated || cut.truncated || m.bytes > 4096)))
                    }))
                }
            }
        }
    )
}
