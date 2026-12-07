package io.github.slg1119.rabbitmq.domain

// Port of ui/src/tap.test.ts: one JUnit test per TS case, same descriptions. Plus the
// fixtures-tap.json check (ui/src/fixtures-tap.ts → JSON).

import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.core.RpcError
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
class TapTest {
    /** A stand-in broker: exchanges by name, bindings per queue/exchange, a queue of messages per tap queue. */
    private class FakeApi(
        val exchanges: Map<String, String> = emptyMap(),
        val sourceBindings: Map<String, List<JsonObject>> = emptyMap(),
        val bindingsOf: Map<String, List<JsonObject>> = emptyMap(),
        messages: List<JsonObject> = emptyList(),
        val stats: JsonObject? = null
    ) : TapApi {
        val calls = mutableListOf<List<Any?>>()
        val declared = mutableSetOf<String>()
        val messages = messages.toMutableList()
        override suspend fun exchange(vhost: String, name: String): JsonObject {
            calls.add(listOf("exchange", vhost, name))
            val type = exchanges[name] ?: throw ApiError("GET → 404 Not Found", 404)
            return buildJsonObject { put("name", name); put("type", type) }
        }
        override suspend fun exchangeBindings(vhost: String, name: String) = sourceBindings[name] ?: emptyList()
        override suspend fun queueBindings(vhost: String, name: String) = bindingsOf[name] ?: throw ApiError("GET → 404 Not Found", 404)
        override suspend fun declare(vhost: String, name: String, args: JsonObject, durable: Boolean) { calls.add(listOf("declare", vhost, name, args, durable)); declared.add(name) }
        override suspend fun bind(vhost: String, exchange: String, queue: String, routingKey: String, args: JsonObject) { calls.add(listOf("bind", vhost, exchange, queue, routingKey, args)) }
        override suspend fun get(vhost: String, queue: String, count: Int, truncate: Int): List<JsonObject> {
            calls.add(listOf("get", vhost, queue, count, truncate))
            if (queue !in declared) throw ApiError("POST → 404 Not Found", 404)
            val taken = messages.take(count)
            repeat(taken.size) { messages.removeAt(0) }
            return taken
        }
        override suspend fun queue(vhost: String, name: String) = stats
        override suspend fun remove(vhost: String, name: String) { calls.add(listOf("remove", vhost, name)); if (!declared.remove(name)) throw ApiError("DELETE → 404", 404) }
        var tracingOn = false
        override suspend fun tracing(vhost: String) = tracingOn
        override suspend fun setTracing(vhost: String, on: Boolean) { calls.add(listOf("tracing", vhost, on)); tracingOn = on }
    }

    private fun binds(calls: List<List<Any?>>) = calls.filter { it[0] == "bind" }.map { listOf(it[2], it[4], it[5]) }
    private fun ids(): () -> String { var n = 0; return { "0000000${++n}".takeLast(8) } }
    private val none = JsonObject(emptyMap())
    private fun json(text: String) = RmqJson.parseToJsonElement(text).jsonObject
    private fun target(vhost: String = "/", exchange: String? = null, queue: String? = null, routingKey: String? = null) = TapTarget(vhost, exchange, queue, routingKey)

    private fun msg(payload: String, extra: Map<String, JsonElement> = emptyMap()) = JsonObject(buildJsonObject {
        put("payload", payload); put("payload_encoding", "string"); put("payload_bytes", payload.toByteArray().size); put("redelivered", false)
        put("exchange", "shop.events"); put("routing_key", "order.created"); put("message_count", 0); putJsonObject("properties") { put("content_type", "application/json") }
    } + extra)

    /** assert.rejects with an error code and, optionally, a message pattern. */
    private suspend fun rejects(code: String, message: Regex? = null, block: suspend () -> Any?) {
        val e = runCatching { block() }.exceptionOrNull()
        assertTrue(e is RpcError && e.code == code && (message == null || message.containsMatchIn(e.message ?: "")), "expected $code ${message ?: ""}, got $e")
    }

    @Test fun `topic exchange - # by default, the given key otherwise, tap queue has the expiring arguments`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val api = FakeApi(exchanges = mapOf("shop.events" to "topic"))
        val r = engine.start(target(exchange = "shop.events"), api)
        assertEquals(TapStartResult("00000001", "orca.tap.00000001", 1), r)
        assertEquals(listOf(listOf("shop.events", "#", none)), binds(api.calls))
        val declare = api.calls.first { it[0] == "declare" }
        assertEquals(JsonObject(TAP_ARGUMENTS + ("x-orca-tap" to JsonPrimitive(true))), declare[3])
        assertEquals(false, declare[4])
        assertEquals(json("""{ "x-expires": 60000, "x-max-length": 1000, "x-overflow": "drop-head", "x-queue-type": "classic" }"""), TAP_ARGUMENTS)
        val r2 = engine.start(target(exchange = "shop.events", routingKey = "order.*"), api)
        assertEquals(listOf("shop.events", "order.*", none), binds(api.calls).last())
        engine.stop(r.tapId); engine.stop(r2.tapId)
    }

    @Test fun `fanout binds with an empty key, direct copies the existing keys or takes the given one`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val api = FakeApi(
            exchanges = mapOf("fan" to "fanout", "pay" to "direct", "empty" to "direct"),
            sourceBindings = mapOf("pay" to listOf(json("""{"routing_key":"capture"}"""), json("""{"routing_key":"refund"}"""), json("""{"routing_key":"capture"}""")))
        )
        engine.start(target(exchange = "fan", routingKey = "ignored"), api)
        assertEquals(listOf(listOf("fan", "", none)), binds(api.calls))
        engine.start(target(exchange = "pay"), api)
        assertEquals(listOf(listOf("pay", "capture", none), listOf("pay", "refund", none)), binds(api.calls).drop(1))
        engine.stopAll()
        engine.start(target(exchange = "pay", routingKey = "refund"), api)
        assertEquals(listOf("pay", "refund", none), binds(api.calls).last())
        rejects("unsupported", Regex("Give a routing key")) { engine.start(target(exchange = "empty"), api) }
        engine.stopAll()
    }

    @Test fun `headers exchange copies binding arguments, takes a JSON match, and refuses without a pattern`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val api = FakeApi(
            exchanges = mapOf("hdr" to "headers", "bare" to "headers"),
            sourceBindings = mapOf(
                "hdr" to listOf(json("""{ "routing_key": "", "arguments": { "x-match": "all", "type": "order", "region": "eu" } }""")),
                "bare" to listOf(json("""{ "routing_key": "", "arguments": { "x-match": "any" } }"""))
            )
        )
        engine.start(target(exchange = "hdr"), api)
        assertEquals(listOf(listOf("hdr", "", json("""{ "x-match": "all", "type": "order", "region": "eu" }"""))), binds(api.calls))
        engine.start(target(exchange = "hdr", routingKey = """{"x-match":"any","type":"refund"}"""), api)
        assertEquals(listOf("hdr", "", json("""{ "x-match": "any", "type": "refund" }""")), binds(api.calls).last())
        rejects("unsupported") { engine.start(target(exchange = "bare"), api) }
        rejects("unsupported", Regex("JSON")) { engine.start(target(exchange = "hdr", routingKey = "order"), api) }
        engine.stopAll()
    }

    @Test fun `queue target copies every binding except the default exchange, default-only is unsupported`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val api = FakeApi(bindingsOf = mapOf(
            "orders.created" to listOf(
                json("""{ "source": "", "routing_key": "orders.created", "arguments": {} }"""),
                json("""{ "source": "shop.events", "routing_key": "order.created", "arguments": {} }"""),
                json("""{ "source": "audit", "routing_key": "", "arguments": { "x-match": "any", "kind": "order" } }""")
            ),
            "orders.created.dlq" to listOf(json("""{ "source": "", "routing_key": "orders.created.dlq", "arguments": {} }"""))
        ))
        val r = engine.start(target(queue = "orders.created"), api)
        assertEquals(2, r.bindings)
        assertEquals(listOf(listOf("shop.events", "order.created", none), listOf("audit", "", json("""{ "x-match": "any", "kind": "order" }"""))), binds(api.calls))
        rejects("unsupported", Regex("through the default exchange, which accepts no extra bindings")) { engine.start(target(queue = "orders.created.dlq"), api) }
        rejects("not_found") { engine.start(target(queue = "missing"), api) }
        rejects("unsupported") { engine.start(target(exchange = ""), api) }
        assertEquals(listOf(listOf("orders.created", r.queue)), engine.list().taps.map { listOf(it.targetQueue, it.queue) })
        engine.stopAll()
    }

    @Test fun `at most three taps, a fourth is refused with limit`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val api = FakeApi(exchanges = mapOf("x" to "topic"))
        repeat(3) { engine.start(target(exchange = "x"), api) }
        rejects("limit") { engine.start(target(exchange = "x"), api) }
        assertEquals(3, engine.size())
        engine.stopAll()
        assertEquals(0, engine.size())
    }

    @Test fun `a failed bind deletes the tap queue, a rejected marker argument retries without it`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val fake = FakeApi(exchanges = mapOf("x" to "topic"))
        val declares = mutableListOf<Pair<JsonObject, Boolean>>()
        val api = object : TapApi by fake {
            override suspend fun declare(vhost: String, name: String, args: JsonObject, durable: Boolean) {
                declares.add(args to durable)
                if ("x-orca-tap" in args) throw ApiError("PUT → 400 Bad Request", 400)
                fake.declare(vhost, name, args, durable)
            }
            override suspend fun bind(vhost: String, exchange: String, queue: String, routingKey: String, args: JsonObject) { throw ApiError("POST → 403 Forbidden", 403) }
        }
        val error = runCatching { engine.start(target(exchange = "x"), api) }.exceptionOrNull()
        assertTrue(Regex("403").containsMatchIn(error?.message ?: ""), error.toString())
        assertEquals(listOf(true to false, false to false), declares.map { ("x-orca-tap" in it.first) to it.second })
        assertTrue(fake.calls.any { it[0] == "remove" && it[2] == "orca.tap.00000001" })
        assertEquals(0, engine.size())
    }

    @Test fun `poll maps messages - seq, timestamp, base64 and truncation, it gets with ack_requeue_false semantics`() = runTest {
        var now = 1_000_000L
        val engine = DefaultTapEngine(backgroundScope, random = ids(), now = { now })
        val big = "x".repeat(100)
        val messages = listOf(
            msg("""{"orderId":"ord_1"}""", mapOf("properties" to json("""{ "content_type": "application/json", "timestamp": 1764000000 }"""))),
            msg("AAEC", mapOf("payload_encoding" to JsonPrimitive("base64"), "payload_bytes" to JsonPrimitive(3), "redelivered" to JsonPrimitive(true), "routing_key" to JsonPrimitive("blob"))),
            msg(big, mapOf("payload_bytes" to JsonPrimitive(5000)))
        )
        val api = FakeApi(exchanges = mapOf("x" to "topic"), messages = messages)
        val tapId = engine.start(target(vhost = "shop", exchange = "x"), api).tapId
        now = 2_000_000L
        val r = engine.poll(tapId, 10.0)
        assertTrue(r.active)
        assertEquals(listOf(1L, 2L, 3L), r.messages.map { it.seq })
        assertEquals(1_764_000_000_000L, r.messages[0].ts)
        assertEquals(2_000_000L, r.messages[1].ts)
        assertEquals(listOf<Any>("base64", "AAEC", 3L, false, true), r.messages[1].let { listOf(it.payloadEncoding, it.payload, it.bytes, it.truncated, it.redelivered) })
        assertEquals(listOf<Any>(true, 5000L), r.messages[2].let { listOf(it.truncated, it.bytes) })
        assertFalse(r.messages[0].truncated)
        val get = api.calls.first { it[0] == "get" }
        assertEquals(listOf<Any?>("shop", "orca.tap.00000001", 10), get.subList(1, 4))
        assertEquals(50_000, get[4])
        val next = engine.poll(tapId)
        assertEquals(TapPollResult(emptyList(), 0, true), next)
        assertEquals(50, api.calls.last { it[0] == "get" }[3])
        engine.poll(tapId, 999.0)
        assertEquals(200, api.calls.last { it[0] == "get" }[3])
        engine.stopAll()
    }

    @Test fun `dropped counts what x-max-length removed, never more than the stats show`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val backlog = (0 until 5).map { i -> msg("m$i", mapOf("message_count" to JsonPrimitive(4 - i + 1))) }
        val fake = FakeApi(exchanges = mapOf("x" to "topic"), messages = backlog, stats = json("""{ "messages": 1, "message_stats": { "publish": 9 } }"""))
        val tapId = engine.start(target(exchange = "x"), fake).tapId
        val r = engine.poll(tapId, 5.0)
        // 9 published, 1 still queued, 5 taken: 3 dropped.
        assertEquals(3, r.dropped)
        val again = engine.poll(tapId, 5.0)
        assertEquals(0, again.dropped)
        engine.stopAll()
    }

    @Test fun `a tap queue that is gone (404) reads as inactive and is forgotten`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val fake = FakeApi(exchanges = mapOf("x" to "topic"))
        val (tapId, queue) = engine.start(target(exchange = "x"), fake)
        fake.declared.remove(queue)
        assertEquals(TapPollResult(emptyList(), 0, false), engine.poll(tapId))
        assertEquals(0, engine.size())
        rejects("not_found") { engine.poll(tapId) }
    }

    @Test fun `stop deletes the tap queue, stopping twice is fine`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val fake = FakeApi(exchanges = mapOf("x" to "topic"))
        val (tapId, queue) = engine.start(target(vhost = "v1", exchange = "x"), fake)
        assertEquals(TapOk(true), engine.stop(tapId))
        assertEquals(listOf(listOf("remove", "v1", queue)), fake.calls.filter { it[0] == "remove" })
        assertEquals(TapOk(true), engine.stop(tapId))
        assertEquals(0, fake.declared.size)
    }

    @Test fun `stopAll deletes every tap queue (deactivate, profile switch)`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val fake = FakeApi(exchanges = mapOf("x" to "topic", "y" to "fanout"))
        engine.start(target(exchange = "x"), fake)
        engine.start(target(exchange = "y"), fake)
        engine.stopAll()
        assertEquals(0, engine.size())
        assertEquals(2, fake.calls.count { it[0] == "remove" })
        assertEquals(0, fake.declared.size)
    }

    @Test fun `a tap without polls stops itself after the idle time`() = runTest {
        val logs = mutableListOf<String>()
        val engine = DefaultTapEngine(backgroundScope, random = ids(), idleMs = 30, log = { logs.add(it) })
        val fake = FakeApi(exchanges = mapOf("x" to "topic"))
        val tapId = engine.start(target(exchange = "x"), fake).tapId
        advanceTimeBy(20); runCurrent()
        engine.poll(tapId)
        advanceTimeBy(20); runCurrent()
        assertEquals(1, engine.size(), "a poll resets the idle timer")
        advanceTimeBy(40); runCurrent()
        assertEquals(0, engine.size())
        assertEquals(0, fake.declared.size)
        assertTrue(Regex("without a poll").containsMatchIn(logs[0]))
    }

    @Test fun `targets are checked`() {
        fun throws(pattern: String, input: String) {
            val e = runCatching { normalizeTarget(RmqJson.parseToJsonElement(input)) }.exceptionOrNull()
            assertTrue(e != null && Regex(pattern).containsMatchIn(e.message ?: ""), "$input → $e")
        }
        throws("exactly one", """{ "vhost": "/", "exchange": "x", "queue": "q" }""")
        throws("exactly one", """{ "vhost": "/" }""")
        throws("vhost", """{ "exchange": "x" }""")
        throws("live tap itself", """{ "vhost": "/", "queue": "orca.tap.ab12cd34" }""")
        assertEquals(TapTarget(vhost = "/", queue = "q"), normalizeTarget(json("""{ "vhost": "/", "queue": "q", "routingKey": "k" }""")))
    }

    @Test fun `toTapMessage tolerates odd fields`() {
        val m = toTapMessage(json("""{ "properties": null }"""), 7, 123)
        assertEquals(TapMessage(seq = 7, ts = 123, exchange = "", routingKey = "", redelivered = false, properties = none, payload = "", payloadEncoding = "string", bytes = 0, truncated = false), m)
    }

    // fixtures-tap.json (from ui/src/fixtures-tap.ts): the check feed decodes as TapMessages.
    @Test fun `tap check fixtures decode as tap messages, newest first, fictional data only`() {
        val fixture = RmqJson.parseToJsonElement(javaClass.getResource("/fixtures/fixtures-tap.json")!!.readText()).jsonObject
        val feed = RmqJson.decodeFromJsonElement(ListSerializer(TapMessage.serializer()), fixture.getValue("feed"))
        assertEquals((6L downTo 1L).toList(), feed.map { it.seq })
        assertTrue(feed.all { it.exchange == "shop.events" && it.payload.toByteArray().size.toLong() == it.bytes && !it.truncated })
        assertEquals(listOf(4L), feed.filter { it.redelivered }.map { it.seq })
        assertEquals("""["tap","queue","/","orders.created"]""", fixture.getValue("ordersKey").jsonPrimitive.content)
        assertEquals(setOf("live-tap", "live-tap-readonly"), fixture.getValue("scenarios").jsonObject.keys)
    }

    // -----------------------------------------------------------------------
    // Firehose mode

    private fun trace(payload: String, headers: Map<String, JsonElement> = emptyMap()) = msg(payload, mapOf(
        "exchange" to JsonPrimitive("amq.rabbitmq.trace"), "routing_key" to JsonPrimitive("publish."),
        "properties" to buildJsonObject { put("headers", JsonObject(buildJsonObject {
            put("exchange_name", ""); putJsonArray("routing_keys") { add("email.send") }; putJsonArray("routed_queues") { add("email.send") }
            putJsonObject("properties") { put("content_type", "application/json"); put("message_id", "m-1") }
        } + headers)) }
    ))
    private fun tracingCalls(api: FakeApi) = api.calls.filter { it[0] == "tracing" }
    private fun fh(queue: String? = null, exchange: String? = null) = TapTarget("/", exchange, queue, null, "firehose", true)

    @Test fun `firehose needs confirmation and a valid mode`() = runTest {
        rejects("invalid_params", Regex("confirmation")) { normalizeTarget(json("""{"vhost":"/","queue":"email.send","mode":"firehose"}""")) }
        rejects("invalid_params", Regex("mode")) { normalizeTarget(json("""{"vhost":"/","queue":"email.send","mode":"spy"}""")) }
        assertEquals(fh(queue = "email.send"), normalizeTarget(json("""{"vhost":"/","queue":"email.send","mode":"firehose","confirmFirehose":true}""")))
        assertEquals(TapTarget("/", queue = "email.send"), normalizeTarget(json("""{"vhost":"/","queue":"email.send","mode":"binding"}""")))
    }

    @Test fun `firehose bindings - publish dot exchange, publish dot for the default exchange and default-exchange queues`() {
        assertEquals("publish.shop.events", firehoseBinding(target(exchange = "shop.events")).first.routingKey)
        assertEquals("publish.", firehoseBinding(target(exchange = "")).first.routingKey)
        assertEquals("publish.", firehoseBinding(target(exchange = "amq.default")).first.routingKey)
        val q = firehoseBinding(target(queue = "email.send"))
        assertEquals("amq.rabbitmq.trace", q.first.source)
        assertEquals(FirehoseFilter(queue = "email.send"), q.second)
    }

    @Test fun `trace messages read as the original message and filter by routed queue`() {
        val t = trace("""{"to":"a@example.test"}""")
        val m = fromTraceMessage(t, 1, 5)
        assertEquals("", m.exchange)
        assertEquals("email.send", m.routingKey)
        assertEquals(json("""{"content_type":"application/json","message_id":"m-1"}"""), m.properties)
        assertEquals("""{"to":"a@example.test"}""", m.payload)
        assertTrue(traceMatches(t, FirehoseFilter(queue = "email.send")))
        val other = trace("x", mapOf("routing_keys" to JsonArray(listOf(JsonPrimitive("search.index"))), "routed_queues" to JsonArray(listOf(JsonPrimitive("search.index")))))
        assertFalse(traceMatches(other, FirehoseFilter(queue = "email.send")))
    }

    @Test fun `firehose tap turns tracing on, binds the trace exchange, keeps matching messages, then restores tracing`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val other = trace("other", mapOf("routing_keys" to JsonArray(listOf(JsonPrimitive("search.index"))), "routed_queues" to JsonArray(listOf(JsonPrimitive("search.index")))))
        val api = FakeApi(messages = listOf(trace("one"), other, trace("two")))
        val r = engine.start(fh(queue = "email.send"), api)
        assertEquals(listOf(listOf<Any?>("tracing", "/", true)), tracingCalls(api))
        assertEquals(listOf(listOf("amq.rabbitmq.trace", "publish.", none)), binds(api.calls))
        assertEquals("firehose", engine.list().taps[0].mode)
        val polled = engine.poll(r.tapId)
        assertEquals(listOf("one", "two"), polled.messages.map { it.payload })
        assertEquals(listOf(1L, 2L), polled.messages.map { it.seq })
        engine.stop(r.tapId)
        assertEquals(listOf(listOf<Any?>("tracing", "/", true), listOf<Any?>("tracing", "/", false)), tracingCalls(api))
    }

    @Test fun `firehose leaves tracing on when it was already on, and while another firehose tap runs`() = runTest {
        val engine = DefaultTapEngine(backgroundScope, random = ids())
        val on = FakeApi().also { it.tracingOn = true }
        val a = engine.start(fh(exchange = ""), on)
        engine.stop(a.tapId)
        assertEquals(emptyList<List<Any?>>(), tracingCalls(on))
        val off = FakeApi()
        val b = engine.start(fh(exchange = ""), off)
        val c = engine.start(fh(queue = "email.send"), off)
        engine.stop(b.tapId)
        assertEquals(listOf(listOf<Any?>("tracing", "/", true)), tracingCalls(off))
        engine.stop(c.tapId)
        assertEquals(listOf(listOf<Any?>("tracing", "/", true), listOf<Any?>("tracing", "/", false)), tracingCalls(off))
    }
}
