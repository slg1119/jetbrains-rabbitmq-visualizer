package io.github.slg1119.rabbitmq.mcp

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.*
import io.github.slg1119.rabbitmq.service.Connection
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.sqs.SqsPublishOptions
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.net.URI
import java.time.Instant
import java.time.format.DateTimeFormatterBuilder
import java.text.Collator
import java.util.Locale
import kotlin.math.floor
import kotlin.math.round

private const val PEEK_PAYLOAD_BYTES = 4096
private const val MAX_MCP_PEEK = 50
private const val MAX_LIST = 500
private const val DEFAULT_LIST = 50
private const val MAX_MCP_PUBLISH_BYTES = 512 * 1024
private const val MAX_SQS_REDRIVE_RATE = 500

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
private fun JsonObject.number(key: String, default: Int, max: Int): Int = integer(key, 1, max) ?: default
private fun JsonObject.integer(key: String, min: Int, max: Int): Int? {
    val value = this[key] ?: return null
    if (value == JsonNull) return null
    val n = (value as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
    require(n != null && n in min.toDouble()..max.toDouble() && n == n.toInt().toDouble()) {
        "$key must be a whole number from $min to $max."
    }
    return n.toInt()
}
private fun JsonObject.objectArg(key: String): JsonObject? = when (val value = this[key]) {
    null, JsonNull -> null
    is JsonObject -> value
    else -> error("$key must be an object.")
}
private fun JsonObject.listFilter() = string("filter")?.takeIf { it.isNotEmpty() }?.let {
    try { Regex(it, RegexOption.IGNORE_CASE) }
    catch (e: IllegalArgumentException) { error("filter is not a valid regular expression: ${e.message}") }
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
private class ConnectedTool(val definition: JsonObject, val run: suspend Connection.(JsonObject) -> JsonElement) {
    val name get() = definition.getValue("name").jsonPrimitive.content
}

fun createTools(service: RabbitService): List<McpTool> {
    val queueTools = queueTools(service)
    val byName = queueTools.associateBy { it.name }
    return (rabbitTools(service) + queueTools).map { tool ->
        McpTool(tool.definition) { args ->
            try {
                val connection = service.connection()
                if (connection.provider.kind == SQS && tool.name.startsWith("rabbitmq_")) {
                    val (name, input) = sqsAlias(tool.name, args)
                    byName.getValue(name).run(connection, input)
                } else {
                    tool.run(connection, args)
                }
            } catch (e: ApiError) {
                val hint = when (e.status) {
                    404 -> "Not found (check the queue name and vhost)"
                    403 -> "Permission denied for this RabbitMQ user"
                    401 -> "Authentication failed (check the username and password in the plugin settings)"
                    400 -> "Rejected by RabbitMQ"
                    null -> "RabbitMQ is unreachable"
                    else -> "RabbitMQ returned an error"
                }
                error("$hint. ${e.message}")
            }
        }
    }
}

private fun sqsAlias(name: String, args: JsonObject): Pair<String, JsonObject> = when (name) {
    "rabbitmq_overview" -> "queue_overview" to args
    "rabbitmq_list_queues" -> "queue_list" to args
    "rabbitmq_get_queue" -> "queue_get" to JsonObject(args + ("queue" to (args["name"] ?: JsonNull)))
    "rabbitmq_peek_messages", "rabbitmq_dlq_summary" -> "queue_peek" to args
    "rabbitmq_publish" -> {
        val exchange = args.string("exchange")
        if (!exchange.isNullOrEmpty() && exchange != "amq.default") {
            throw failure("not_permitted", "Publishing to exchanges is not available for SQS profiles; use queue_* tools.")
        }
        val queue = args["queue"]?.takeUnless { it == JsonNull } ?: args["routing_key"]
        "queue_publish" to JsonObject(args + mapOf("queue" to (queue ?: JsonNull), "contentType" to (args["content_type"] ?: JsonNull)))
    }
    "rabbitmq_redrive_dlq" -> "queue_redrive" to args
    else -> throw failure("not_permitted", "$name is not available for SQS profiles; use queue_* tools.")
}

private fun tool(name: String, description: String, fields: Map<String, String> = emptyMap(), required: List<String> = emptyList(), read: Boolean = true, destructive: Boolean = false, run: suspend Connection.(JsonObject) -> JsonElement) =
    ConnectedTool(buildJsonObject {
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
    }, run)

private fun rabbitTools(service: RabbitService): List<ConnectedTool> {
    suspend fun Connection.guard(action: String) {
        if (readOnly) throw failure("not_permitted", "$action is disabled: readOnly is on.")
        if (service.host.settings.get("mcpAllowWrites") != JsonPrimitive(true)) throw failure("not_permitted", "$action is disabled: mcpAllowWrites is off.")
    }
    return listOf(
        tool("cluster", "Read-only cluster health across virtual hosts: plain-English warnings, node resource usage and alarms, partitions, quorum queues with offline members or missing leaders, and leader imbalance.") {
            readCluster(service)
        },
        tool("dlq_summary", "Read-only summary of the latest x-death entries of up to 50 messages: reasons, source queues and exchanges, counts and timestamps. Reads with requeue (nothing intentionally removed; RabbitMQ may mark messages redelivered or reorder them). Refused when the plugin's readOnly setting is on.", mapOf("vhost" to "string", "queue" to "string"), listOf("queue"), false) { a ->
            val queue = a.required("queue")
            val vhost = a.vhost(config)
            readDlqSummary(service, vhost, queue)
        },
        tool("overview", "Status snapshot of the watched RabbitMQ broker, including totals, alert reasons, nodes, DLQs and largest queues.") {
            overviewAnswer(service.poll(), config, false)
        },
        tool("list_queues", "Lists queues largest first with message counts, consumers and rates.", mapOf("filter" to "string","vhost" to "string","nonEmptyOnly" to "boolean","limit" to "integer")) { a ->
            val c = this
            val vhost = a.string("vhost").orEmpty().ifEmpty { c.config.vhost }
            val filter = a.listFilter()
            val limit = a.number("limit", 50, 500)
            val nonEmpty = a.bool("nonEmptyOnly", false)
            val raw = service.client.listFlowQueues(c.config, c.password, vhost)
            val rows = buildRows(raw.map { RmqJson.decodeFromJsonElement(RawQueue.serializer(), it) }, c.config, false)
                .filter { (vhost.isEmpty() || it.vhost == vhost) && (filter == null || filter.containsMatchIn(it.name)) && (!nonEmpty || it.messages > 0) }
                .sortedWith(compareByDescending<QueueRow> { it.messages }.thenBy { it.vhost }.thenBy { it.name })
            buildJsonObject { put("vhost", vhost.ifEmpty { "(all)" }); put("matched", rows.size); put("returned", minOf(rows.size, limit)); put("truncated", rows.size > limit); put("queues", JsonArray(rows.take(limit).map { it.summary() })) }
        },
        tool("get_queue", "Details and bindings of one queue.", mapOf("vhost" to "string","name" to "string"), listOf("name")) { a ->
            val c = this; val v = a.vhost(c.config); val name = a.required("name")
            queueDetail(service.client.getQueue(c.config,c.password,v,name) as? JsonObject ?: buildJsonObject {}, service.client.listQueueBindings(c.config,c.password,v,name))
        },
        tool("peek_messages", "Reads up to 50 messages and requeues them; may mark redelivered and reorder.", mapOf("vhost" to "string","queue" to "string","count" to "integer"), listOf("queue"), false) { a ->
            val q = a.required("queue"); val count = a.number("count",5,50)
            service.mutate("Peek", this) { c ->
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
            val v = a.vhost(config); val routing = q ?: key; val exchange = if(ex == "amq.default") "" else ex
            val result = publishMessages(service, buildJsonObject {
                put("vhost",v); put("exchange",exchange); put("routingKey",routing); put("payload",payload); put("persistent",a.bool("persistent",true))
                a.string("content_type")?.let { put("contentType",it) }; listOf("headers","properties").forEach { k -> a[k]?.let { put(k,it) } }
            }, existing = this)
            val routed = result["routed"]?.jsonPrimitive?.intOrNull == 1
            buildJsonObject { put("routed",routed); put("vhost",v); put("exchange",exchange.ifEmpty { "(default)" }); put("routing_key",routing); if(!routed) put("warning","RabbitMQ did not route the message to any queue; it was dropped.") }
        },
        tool("redrive_dlq", "Move dead-letter messages to a target queue; requires explicitly enabled MCP writes.", mapOf("vhost" to "string","from" to "string","to" to "string","count" to "integer","strip_x_death" to "boolean"), listOf("from"), false, true) { a ->
            guard("Redrive")
            val from = a.required("from"); val v = a.vhost(config)
            val to = a.string("to")?.takeIf { it.isNotBlank() } ?: redriveTargets(service,v,from,existing=this)["suggested"]?.jsonPrimitive?.contentOrNull ?: error("No source queue detected; pass to.")
            val count = if(a["count"] == null || a["count"] == JsonNull || a["count"] == JsonPrimitive("all")) JsonPrimitive("all") else JsonPrimitive(a.number("count",1,10000))
            val result = redrive(service,buildJsonObject { put("vhost",v); put("from",from); put("to",to); put("count",count); put("stripXDeath",a.bool("strip_x_death",true)) },existing=this)
            JsonObject(result + mapOf("vhost" to JsonPrimitive(v),"from" to JsonPrimitive(from),"to" to JsonPrimitive(to)))
        },
        tool("tap", "Temporarily copy messages from an exchange or queue bindings; requires explicitly enabled MCP writes.", mapOf("vhost" to "string","exchange" to "string","queue" to "string","routing_key" to "string","seconds" to "integer","max_messages" to "integer"), read=false) { a ->
            guard("Live tap")
            val ex = a.string("exchange"); val q = a.string("queue"); val routing = a.string("routing_key")
            require((ex == null) != (q == null)) { "Give either exchange or queue." }
            require(q == null || (q.isNotBlank() && routing == null)) { "routing_key applies to an exchange only." }
            val seconds = a.number("seconds",10,30); val max = a.number("max_messages",50,MAX_TAP_POLL)
            service.mutate("Live tap", this) { c ->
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

private val mcpTimestamp = DateTimeFormatterBuilder().appendInstant(3).toFormatter()

private fun overviewAnswer(s: Snapshot, c: Config, sqs: Boolean, legacy: Boolean = true): JsonObject {
    val sanitize = sqs || s.broker == SQS
    require(s.status != "error") {
        if (sanitize) "SQS is unreachable or refused the request."
        else "RabbitMQ is unreachable or refused the request: ${s.error}"
    }
    val raw = RmqJson.encodeToJsonElement(Snapshot.serializer(), s).jsonObject
    return buildJsonObject {
        listOf("status","url","cluster","version","level","reasons","objects","queueCount").forEach { k -> raw[k]?.let { put(k, it) } }
        if (sanitize) put("url", sqsOrigin(s.url))
        if (!legacy) {
            put("cluster", raw["cluster"] ?: JsonNull)
            put("version", raw["version"] ?: JsonNull)
        }
        val instant = Instant.ofEpochMilli(s.fetchedAt)
        put("fetchedAt", if (s.fetchedAt == 0L) JsonNull else JsonPrimitive(if (legacy) instant.toString() else mcpTimestamp.format(instant)))
        putJsonObject("filters") { put("vhost", c.vhost.ifEmpty { "(all)" }); put("queueRegex", if(c.queueFilter.isEmpty()) JsonNull else JsonPrimitive(c.queueFilter)); put("thresholdMetric", s.metric); put("warnAt", c.warnAt); put("dangerAt", c.dangerAt) }
        put("totals",RmqJson.encodeToJsonElement(Totals.serializer(),s.totals.copy(publishRate=round(s.totals.publishRate*100)/100,deliverRate=round(s.totals.deliverRate*100)/100)))
        put("nodes",JsonArray(s.nodes.map { n -> buildJsonObject {
            put("name",n.name); put("running",n.running); put("memAlarm",n.memAlarm); put("diskAlarm",n.diskAlarm)
            put("memUsedPct",if(n.memLimit == 0L) JsonNull else JsonPrimitive(round(n.memUsed.toDouble()/n.memLimit*100).toInt()))
        } }))
        fun QueueRow.brief() = buildJsonObject { put("vhost",vhost); put("name",name); put("messages",messages) }
        putJsonObject("dlq") { put("queues",s.dlq.queues); put("messages",s.dlq.messages); put("nonEmpty",JsonArray(s.queues.filter { it.isDlq && it.messages > 0 }.take(20).map { it.brief() })) }
        putJsonObject("stalled") { put("queues",s.stalled.queues); put("messages",s.stalled.messages); put("top",JsonArray(s.queues.filter { !it.isDlq && it.messages > 0 && it.consumers == 0L && (!sqs || it.consumersUnknown != true) }.take(10).map { it.brief() })) }
        if(s.watched.isNotEmpty()) put("watched",JsonArray(s.watched.map { w -> buildJsonObject {
            put("vhost",w.vhost); put("name",w.name); put("exists",w.row != null); put("value",w.value?.let { JsonPrimitive(it) } ?: JsonNull)
            put("level",w.level); put("reasons",JsonArray(w.reasons.map { JsonPrimitive(it) })); put("consumers",w.row?.consumers?.let { JsonPrimitive(it) } ?: JsonNull)
            put("warnAt",w.warnAt?.let { JsonPrimitive(it) } ?: JsonNull); put("dangerAt",w.dangerAt?.let { JsonPrimitive(it) } ?: JsonNull)
        } }))
        put("topQueues", JsonArray(s.queues.take(10).map { it.summary() }))
    }
}

private fun sqsOrigin(url: String): String {
    val uri = runCatching { URI(url) }.getOrNull() ?: return ""
    val scheme = uri.scheme?.lowercase() ?: return ""
    val host = uri.host?.lowercase() ?: return ""
    val port = uri.port
    val defaultPort = when (scheme) {
        "http" -> 80
        "https" -> 443
        else -> return ""
    }
    return "$scheme://$host" + if (port >= 0 && port != defaultPort) ":$port" else ""
}

private fun queueTool(
    name: String, title: String, description: String, fields: Map<String, JsonObject> = emptyMap(),
    required: List<String> = emptyList(), read: Boolean = true, destructive: Boolean = false,
    run: suspend Connection.(JsonObject) -> JsonElement,
) = ConnectedTool(buildJsonObject {
    put("name", "queue_$name")
    put("title", title)
    put("description", description)
    putJsonObject("inputSchema") {
        put("type", "object")
        put("properties", JsonObject(fields))
        if (required.isNotEmpty()) put("required", JsonArray(required.map(::JsonPrimitive)))
        put("additionalProperties", false)
    }
    putJsonObject("annotations") {
        put("readOnlyHint", read)
        put("destructiveHint", destructive)
        put("idempotentHint", read)
        put("openWorldHint", false)
    }
}, run)

private fun field(type: String, description: String? = null) = buildJsonObject {
    put("type", type)
    description?.let { put("description", it) }
}

private fun integerField(min: Int, max: Int, default: Int? = null, description: String? = null) = buildJsonObject {
    put("type", "integer")
    put("minimum", min)
    put("maximum", max)
    default?.let { put("default", it) }
    description?.let { put("description", it) }
}

private fun queueTools(service: RabbitService): List<ConnectedTool> {
    val vhost = field("string", "RabbitMQ virtual host or SQS region. Optional for the active profile.")
    val queue = field("string", "Queue name.")
    val string = field("string")
    return listOf(
        queueTool("overview", "Queue broker overview",
            "Status snapshot of the active broker, including alert levels, totals, dead-letter queues, watched queues and broker capabilities.") {
            val snapshot = service.poll()
            val answer = overviewAnswer(snapshot, config, provider.kind == SQS, legacy = false)
            JsonObject(answer + mapOf(
                "broker" to JsonPrimitive(provider.kind),
                "capabilities" to RmqJson.encodeToJsonElement(Capabilities.serializer(), provider.capabilities),
            ))
        },
        queueTool("list", "List queues",
            "Lists queues by message depth, with ready and unacked counts, consumers and rates when available, DLQ status, and FIFO and delayed counts on SQS.",
            mapOf("filter" to field("string", "Case-insensitive regular expression on the queue name."),
                "nonEmptyOnly" to buildJsonObject {
                    put("type", "boolean")
                    put("description", "Only queues holding messages.")
                    put("default", false)
                },
                "limit" to integerField(1, MAX_LIST, DEFAULT_LIST, "Most queues to return."))) { args ->
            queueList(args)
        },
        queueTool("get", "Get queue details", "Returns detail for one queue on the active broker.",
            mapOf("vhost" to vhost, "queue" to queue), listOf("queue")) { args ->
            provider.queueDetail(args.vhost(config), args.required("queue"))
        },
        queueTool("peek", "Peek at queue messages",
            "Reads and requeues up to $MAX_MCP_PEEK messages. Payloads are cut to ${PEEK_PAYLOAD_BYTES / 1024} KiB each. SQS peek raises the receive count and refuses queues that could dead-letter. Refused in read-only mode.",
            mapOf("vhost" to vhost, "queue" to queue, "count" to integerField(1, MAX_MCP_PEEK, 5, "How many messages to read.")),
            listOf("queue"), read = false) { args ->
            val name = args.required("queue")
            val count = args.number("count", 5, MAX_MCP_PEEK)
            val host = args.vhost(config)
            service.mutate("Peek at \"$name\"", this) {
                if (provider is SqsBroker) {
                    val guard = provider.peekGuard(name)
                    if (guard.blocked) throw failure("not_permitted",
                        "Peeking $name could move messages to ${guard.deadLetterQueue} (maxReceiveCount ${guard.maxReceiveCount}); peek it from the panel if you mean it.")
                }
                queuePeekAnswer(provider.getMessages(host, name, count, requeue = true), host, name)
            }
        },
        queueTool("publish", "Publish a queue message",
            "Publishes a UTF-8 message directly to a queue. Supports SQS FIFO and delay options. Refused in read-only mode or when mcpAllowWrites is off.",
            mapOf("vhost" to vhost, "queue" to queue, "payload" to string, "contentType" to string,
                "headers" to schema("headers", "object", "publish"),
                "sqs" to buildJsonObject {
                    put("type", "object")
                    putJsonObject("properties") {
                        put("messageGroupId", string)
                        put("deduplicationId", string)
                        put("delaySeconds", integerField(0, 900))
                    }
                    put("additionalProperties", false)
                }),
            listOf("queue", "payload"), read = false) { args ->
            val name = args.required("queue")
            val payload = args.string("payload") ?: error("payload is required (a string).")
            require(payload.toByteArray().size <= MAX_MCP_PUBLISH_BYTES) { "payload is over ${MAX_MCP_PUBLISH_BYTES / 1024} KiB." }
            val contentType = args.string("contentType")
            val headers = args.objectArg("headers")
            headers?.forEach { (key, value) ->
                require(value is JsonPrimitive && value != JsonNull &&
                    (value.isString || value.booleanOrNull != null || value.doubleOrNull?.isFinite() == true)) {
                    "headers.$key must be a string, number or boolean."
                }
            }
            val options = args.objectArg("sqs")?.let {
                SqsPublishOptions(it.string("messageGroupId"), it.string("deduplicationId"), it.integer("delaySeconds", 0, 900))
            }
            guardQueueWrites(service, "Publish")
            val host = args.vhost(config)
            service.mutate("Publish", this) {
                val input = PublishInput(host, "", name, payload, contentType = contentType, headers = headers, persistent = true)
                val result = provider.publish(BrokerPublishInput(input, options))
                buildJsonObject {
                    put("routed", result.routed)
                    put("vhost", host)
                    put("exchange", "(default)")
                    put("routing_key", name)
                    if (!result.routed) put("warning", "RabbitMQ did not route the message to any queue; it was dropped.")
                }
            }
        },
        queueTool("redrive", "Redrive queue messages",
            "Redrives dead-letter messages to their source or a selected queue. On SQS it starts an asynchronous move task. Refused in read-only mode or when mcpAllowWrites is off.",
            mapOf("vhost" to vhost, "from" to queue, "to" to queue,
                "count" to buildJsonObject {
                    schema("count", "integer", "redrive_dlq").forEach { (key, value) -> put(key, value) }
                    put("description", "How many messages to move. SQS move tasks always move every message, so SQS only accepts \"all\".")
                },
                "maxPerSecond" to integerField(1, MAX_SQS_REDRIVE_RATE, description = "SQS only: cap on messages moved per second. RabbitMQ ignores it.")),
            listOf("from"), read = false, destructive = true) { args ->
            val from = args.required("from")
            val to = args.string("to")?.takeIf { it.isNotBlank() }
            val count = redriveCount(args["count"])
            guardQueueWrites(service, "Redrive")
            val sqs = provider as? SqsBroker
            if (sqs == null) {
                queueRabbitRedrive(service, args.vhost(config), from, to, count)
            } else {
                require(count == JsonPrimitive("all")) {
                    "SQS move tasks always move every message in the queue; pass count \"all\" (optionally with maxPerSecond)."
                }
                val maxPerSecond = args.integer("maxPerSecond", 1, MAX_SQS_REDRIVE_RATE)
                service.mutate("Redrive from \"$from\"", this) {
                    val result = sqs.redrive(from, to, maxPerSecond)
                    buildJsonObject {
                        put("method", "move-task")
                        result.taskHandle?.let { put("taskHandle", it) }
                    }
                }
            }
        },
    )
}

private suspend fun Connection.guardQueueWrites(service: RabbitService, action: String) {
    if (readOnly) throw failure("not_permitted", "$action is disabled: the RabbitMQ Visualizer readOnly setting is on.")
    if (service.host.settings.get("mcpAllowWrites") != JsonPrimitive(true)) {
        throw failure("not_permitted", "$action is disabled: the RabbitMQ Visualizer setting \"Let agents publish and redrive through the MCP server\" (mcpAllowWrites) is off.")
    }
}

private fun redriveCount(raw: JsonElement?): JsonPrimitive {
    if (raw == null || raw == JsonNull || raw == JsonPrimitive("all")) return JsonPrimitive("all")
    val n = (raw as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
    require(n != null && n in 1.0..MAX_REDRIVE.toDouble() && n == n.toInt().toDouble()) {
        "count must be \"all\" or a whole number from 1 to $MAX_REDRIVE."
    }
    return JsonPrimitive(n.toInt())
}

private suspend fun Connection.queueRabbitRedrive(service: RabbitService, vhost: String, from: String, to: String?, count: JsonPrimitive): JsonObject {
    val target = to ?: redriveTargets(service, vhost, from, existing = this)["suggested"]?.jsonPrimitive?.contentOrNull
        ?: error("No source queue detected for \"$from\" in vhost \"$vhost\"; pass \"to\".")
    val result = redrive(service, buildJsonObject {
        put("vhost", vhost)
        put("from", from)
        put("to", target)
        put("count", count)
        put("stripXDeath", true)
    }, existing = this)
    return JsonObject(result + mapOf("vhost" to JsonPrimitive(vhost), "from" to JsonPrimitive(from), "to" to JsonPrimitive(target)))
}

private fun knownRate(rate: Double?): JsonElement =
    rate?.takeIf { it.isFinite() }?.let { JsonPrimitive(floor(it * 100 + 0.5) / 100) } ?: JsonNull

private suspend fun Connection.queueList(args: JsonObject): JsonObject {
    val filter = args.listFilter()
    val nonEmpty = args.bool("nonEmptyOnly", false)
    val limit = args.number("limit", DEFAULT_LIST, MAX_LIST)
    val sqs = provider.kind == SQS
    val vhost = if (sqs) args.string("vhost").orEmpty() else config.vhost
    val raw = provider.fetchRaw().queues
    val rows = buildRows(raw, if (sqs) config.copy(dlqPattern = "") else config, filtered = false).zip(raw)
    val collator = Collator.getInstance(Locale.ENGLISH)
    val matches = rows.filter { (row, _) ->
        (vhost.isEmpty() || row.vhost == vhost) && (filter == null || filter.containsMatchIn(row.name)) &&
            (!nonEmpty || row.messages > 0 || (row.delayed ?: 0) > 0)
    }.sortedWith(
        compareByDescending<Pair<QueueRow, RawQueue>> { it.first.messages }
            .thenBy(collator) { it.first.vhost }
            .thenBy(collator) { it.first.name }
    )
    val returned = matches.take(limit).map { (row, queue) ->
        buildJsonObject {
            row.summary().forEach { (key, value) -> put(key, value) }
            put("consumers", queue.consumers?.takeIf { provider.capabilities.consumers }?.let(::JsonPrimitive) ?: JsonNull)
            put("publishRate", knownRate(queue.message_stats?.publish_details?.rate))
            put("deliverRate", knownRate(queue.message_stats?.deliver_get_details?.rate))
            put("isDlq", if (sqs) !row.sqs?.sourceQueues.isNullOrEmpty() else row.isDlq)
            if (sqs) {
                put("fifo", row.sqs?.fifo ?: false)
                put("delayed", row.delayed ?: 0)
            }
        }
    }
    return buildJsonObject {
        put("vhost", vhost.ifEmpty { "(all)" })
        put("matched", matches.size)
        put("returned", returned.size)
        put("truncated", matches.size > limit)
        put("queues", JsonArray(returned))
    }
}

private fun queuePeekAnswer(raw: JsonArray, vhost: String, queue: String): JsonObject {
    val messages = raw.map { toPeek(it as? JsonObject ?: buildJsonObject {}) }
    return buildJsonObject {
        put("vhost", vhost)
        put("queue", queue)
        put("returned", messages.size)
        val depth = (raw.lastOrNull() as? JsonObject)?.get("message_count") as? JsonPrimitive
        put("queueDepth", depth?.takeUnless { it.isString }?.longOrNull?.plus(messages.size) ?: 0)
        put("messages", JsonArray(messages.map { message ->
            val cut = truncateUtf8(message.payload, PEEK_PAYLOAD_BYTES)
            val fields = RmqJson.encodeToJsonElement(PeekMessage.serializer(), message.copy(payload = cut.text)).jsonObject
            JsonObject(fields - "remaining" + ("truncated" to JsonPrimitive(cut.truncated || message.bytes > PEEK_PAYLOAD_BYTES)))
        }))
    }
}
