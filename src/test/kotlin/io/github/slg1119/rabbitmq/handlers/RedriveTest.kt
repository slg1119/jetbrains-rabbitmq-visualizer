package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.URLDecoder
import java.util.Base64

/**
 * A tiny in-memory broker behind the HTTP transport (port of the TS test's stubbed fetch): queues hold
 * messages, `/get` takes them, publish to the default exchange appends to the queue named by the
 * routing key. Unknown GETs answer [].
 */
internal class FakeBroker(
    val queues: MutableMap<String, MutableList<Msg>>,
    private val shovels: Boolean = false,
    private val failPublish: ((Call, Int) -> Boolean)? = null,
) : HttpTransport {
    data class Msg(val payload: String, val payloadEncoding: String, val properties: JsonObject, val routingKey: String? = null)
    data class Call(val method: String, val path: String, val body: JsonObject?)

    val calls = mutableListOf<Call>()
    private var publishes = 0

    private fun json(data: JsonElement?, status: Int = 200) = HttpResponseSpec(status, data?.toString() ?: "")
    private fun notFound() = json(buildJsonObject { put("error", "Object Not Found"); put("reason", "Not Found") }, 404)

    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
        val uri = URI.create(request.url)
        val path = uri.rawPath
        val method = request.method
        val call = Call(method, path, request.body?.let { RmqJson.parseToJsonElement(it) as? JsonObject })
        val parts = path.split('/').map { URLDecoder.decode(it, Charsets.UTF_8) }
        if (path == "/api/overview") return json(JsonObject(emptyMap()))
        if (method == "GET" && Regex("^/api/queues(/[^/]+)?$").matches(path)) {
            return json(JsonArray(queues.map { (name, q) ->
                buildJsonObject { put("name", name); put("vhost", "/"); put("messages", q.size); put("messages_ready", q.size); put("arguments", JsonObject(emptyMap())) }
            }))
        }
        calls.add(call)
        if (path == "/api/shovels") return if (shovels) json(JsonArray(emptyList())) else notFound()
        if (method == "GET" && parts.getOrNull(1) == "api" && parts.getOrNull(2) == "shovels") return json(JsonArray(emptyList()))
        if (parts.getOrNull(2) == "parameters" && parts.getOrNull(3) == "shovel") return if (method == "PUT") json(null, 201) else json(buildJsonObject { put("error", "not found") }, 404)
        if (parts.getOrNull(2) == "queues" && parts.size == 5 && method == "GET") {
            val q = queues[parts[4]] ?: return notFound()
            return json(buildJsonObject { put("name", parts[4]); put("vhost", "/"); put("messages", q.size); put("messages_ready", q.size) })
        }
        if (parts.getOrNull(2) == "queues" && parts.getOrNull(5) == "get" && method == "POST") {
            val q = queues[parts[4]] ?: mutableListOf()
            val count = call.body?.get("count")?.jsonPrimitive?.int ?: 1
            val ack = call.body?.get("ackmode")?.jsonPrimitive?.content == "ack_requeue_false"
            val taken = if (ack) List(minOf(count, q.size)) { q.removeAt(0) } else q.take(count)
            return json(JsonArray(taken.mapIndexed { i, m ->
                buildJsonObject {
                    put("payload", m.payload); put("payload_encoding", m.payloadEncoding); put("properties", m.properties)
                    put("payload_bytes", m.payload.length); put("redelivered", false); put("exchange", "")
                    put("routing_key", m.routingKey ?: parts[4]); put("message_count", q.size - if (ack) 0 else i + 1)
                }
            }))
        }
        if (parts.getOrNull(2) == "exchanges" && parts.getOrNull(5) == "publish" && method == "POST") {
            publishes++
            if (failPublish?.invoke(call, publishes) == true) return json(buildJsonObject { put("error", "internal"); put("reason", "boom") }, 500)
            val body = call.body!!
            val q = queues[body["routing_key"]!!.jsonPrimitive.content] ?: return json(buildJsonObject { put("routed", false) })
            q.add(Msg(body["payload"]!!.jsonPrimitive.content, body["payload_encoding"]!!.jsonPrimitive.content, body["properties"]!!.jsonObject))
            return json(buildJsonObject { put("routed", true) })
        }
        return if (method == "GET") json(JsonArray(emptyList())) else json(null)
    }
}

internal fun btoa(s: String): String = Base64.getEncoder().encodeToString(s.toByteArray(Charsets.ISO_8859_1))
internal fun atob(s: String): String = String(Base64.getDecoder().decode(s), Charsets.ISO_8859_1)
internal fun obj(text: String): JsonObject = RmqJson.parseToJsonElement(text).jsonObject

/** A service with only the message handlers, no poll loop (so no poll requests either). */
internal fun messageService(transport: HttpTransport, scope: CoroutineScope, readOnly: Boolean = false): RabbitService {
    val host = TestHost()
    if (readOnly) host.settings.set("readOnly", JsonPrimitive(true))
    return RabbitService(host, transport, scope).also { MessageHandlers.register(it) }
}

internal suspend fun RabbitService.request(name: String, input: String): JsonObject = registry.dispatch(name, obj(input)).jsonObject
internal suspend fun RabbitService.refusal(name: String, input: String): RpcError =
    runCatching { request(name, input) }.exceptionOrNull() as? RpcError ?: error("$name was not refused")

/** Port of ui/src/handlers/redrive.test.ts. */
class RedriveTest {
    private fun dead(i: Int) = FakeBroker.Msg(
        payload = if (i == 2) btoa("\u0000binary") else "{\"n\":$i}",
        payloadEncoding = if (i == 2) "base64" else "string",
        properties = obj("""{"delivery_mode":2,"content_type":"application/json","headers":{"x-death":[{"count":1,"queue":"src","reason":"rejected"}],"x-first-death-reason":"rejected","tenant":"acme"}}"""),
    )

    @Test fun `redrive republishes N messages to the target with stripped headers and the original encoding`() = runTest {
        val queues = mutableMapOf("dlq" to listOf(0, 1, 2, 3, 4).map(::dead).toMutableList(), "src" to mutableListOf())
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.redrive", """{"vhost":"/","from":"dlq","to":"src","count":3,"stripXDeath":true}""")
        assertEquals(obj("""{"moved":3,"failed":0,"returned":0,"method":"republish"}"""), result)
        assertEquals(2, queues["dlq"]!!.size)
        assertEquals(3, queues["src"]!!.size)
        val gets = broker.calls.filter { it.path.endsWith("/get") }
        assertEquals(1, gets.size)
        assertEquals(JsonPrimitive("ack_requeue_false"), gets[0].body?.get("ackmode"))
        assertEquals(JsonPrimitive(3), gets[0].body?.get("count"))
        assertFalse(gets[0].body!!.containsKey("truncate"), "whole payloads")
        val publishes = broker.calls.filter { it.path.endsWith("/publish") }
        assertEquals(3, publishes.size)
        assertTrue(publishes.all { it.path == "/api/exchanges/%2F/amq.default/publish" && it.body?.get("routing_key") == JsonPrimitive("src") })
        assertEquals(JsonPrimitive("base64"), publishes[2].body?.get("payload_encoding"))
        assertEquals(JsonPrimitive(btoa("\u0000binary")), publishes[2].body?.get("payload"))
        assertEquals(obj("""{"delivery_mode":2,"content_type":"application/json","headers":{"tenant":"acme"}}"""), publishes[0].body?.get("properties"))
        // Without stripping, x-death stays.
        worker.request("rmq.redrive", """{"vhost":"/","from":"dlq","to":"src","count":"all","stripXDeath":false}""")
        assertEquals(0, queues["dlq"]!!.size)
        assertNotNull(queues["src"]!![3].properties["headers"]!!.jsonObject["x-death"])
    }

    @Test fun `a publish failure mid-batch returns the rest to the source queue`() = runTest {
        val queues = mutableMapOf("dlq" to listOf(0, 1, 3, 4, 5).map(::dead).toMutableList(), "src" to mutableListOf())
        // The third publish to src fails; the returns to dlq succeed.
        val broker = FakeBroker(queues, failPublish = { call, n -> call.body?.get("routing_key") == JsonPrimitive("src") && n == 3 })
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.redrive", """{"vhost":"/","from":"dlq","to":"src","count":"all","stripXDeath":true}""")
        assertEquals(JsonPrimitive(2), result["moved"])
        assertEquals(JsonPrimitive(3), result["failed"])
        assertEquals(JsonPrimitive(3), result["returned"])
        assertTrue(result["error"]!!.jsonPrimitive.content.contains("500"))
        assertEquals(2, queues["src"]!!.size)
        assertEquals(3, queues["dlq"]!!.size, "nothing lost")
        assertEquals(listOf("{\"n\":3}", "{\"n\":4}", "{\"n\":5}"), queues["dlq"]!!.map { it.payload })
        // Returned messages keep their x-death headers.
        assertNotNull(queues["dlq"]!![0].properties["headers"]!!.jsonObject["x-death"])
    }

    @Test fun `redrive uses a dynamic shovel when the shovel plugin answers`() = runTest {
        val queues = mutableMapOf("dlq" to listOf(0, 1, 3, 4, 5).map(::dead).toMutableList(), "src" to mutableListOf())
        val broker = FakeBroker(queues, shovels = true)
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.redrive", """{"vhost":"/","from":"dlq","to":"src","count":3,"stripXDeath":false}""")
        assertEquals(JsonPrimitive("shovel"), result["method"])
        val put = broker.calls.find { it.method == "PUT" && it.path.startsWith("/api/parameters/shovel/%2F/") }
        assertNotNull(put, "PUT shovel parameter")
        val value = put!!.body!!["value"]!!.jsonObject
        assertEquals(JsonPrimitive("dlq"), value["src-queue"])
        assertEquals(JsonPrimitive("src"), value["dest-queue"])
        assertEquals(JsonPrimitive(3), value["src-delete-after"])
        assertEquals(JsonPrimitive("on-confirm"), value["ack-mode"])
        assertEquals(JsonPrimitive("amqp:///%2F"), value["src-uri"])
        assertTrue(broker.calls.any { it.method == "GET" && it.path == "/api/shovels/%2F" }, "polled shovel status")
        assertTrue(broker.calls.any { it.method == "DELETE" && it.path == put.path }, "deleted the parameter")
        assertFalse(broker.calls.any { it.path.endsWith("/get") }, "no republish")
        // stripXDeath falls back to republish even with shovels.
        val stripped = worker.request("rmq.redrive", """{"vhost":"/","from":"dlq","to":"src","count":1,"stripXDeath":true}""")
        assertEquals(JsonPrimitive("republish"), stripped["method"])
    }

    @Test @DisplayName("redrive targets detect the source; bad input and a missing target are refused")
    fun `redrive targets detect the source - bad input and a missing target are refused`() = runTest {
        val queues = mutableMapOf("jobs.dlq" to mutableListOf(dead(0)), "jobs" to mutableListOf(), "other" to mutableListOf<FakeBroker.Msg>())
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope)
        val info = worker.request("rmq.redriveTargets", """{"vhost":"/","queue":"jobs.dlq"}""")
        assertEquals(obj("""{"queues":["jobs","other"],"suggested":"jobs","reason":"name","shovel":false}"""), info)
        val missing = worker.refusal("rmq.redrive", """{"vhost":"/","from":"jobs.dlq","to":"gone","count":1,"stripXDeath":true}""")
        assertEquals("invalid_params", missing.code)
        assertEquals(1, queues["jobs.dlq"]!!.size)
        val same = worker.refusal("rmq.redrive", """{"vhost":"/","from":"jobs","to":"jobs","count":1,"stripXDeath":true}""")
        assertEquals("invalid_params", same.code)
        val tooMany = worker.refusal("rmq.redrive", """{"vhost":"/","from":"jobs.dlq","to":"jobs","count":20000,"stripXDeath":true}""")
        assertEquals("invalid_params", tooMany.code)
    }

    @Test fun `search fetch asks for up to 500 requeued messages with trimmed payloads`() = runTest {
        val queues = mutableMapOf("jobs" to MutableList(600) { i -> dead(if (i == 2) 0 else i) })
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.searchFetch", """{"vhost":"/","queue":"jobs","count":900}""")
        val get = broker.calls.find { it.path.endsWith("/get") }!!
        assertEquals(JsonPrimitive(500), get.body?.get("count"))
        assertEquals(JsonPrimitive("ack_requeue_true"), get.body?.get("ackmode"))
        assertNotNull(get.body?.get("truncate")?.jsonPrimitive?.intOrNull)
        assertEquals(500, result["messages"]!!.jsonArray.size)
        assertEquals(600, queues["jobs"]!!.size)
    }

    @Test fun `peek of 100 large messages stays under the 1 MiB answer cap and marks trimmed payloads`() = runTest {
        // The fake broker ignores `truncate`, like a server that hands back whole 50 KB payloads.
        fun big(i: Int) = when (i) {
            7 -> FakeBroker.Msg(btoa("x".repeat(40_000)), "base64", JsonObject(emptyMap()))
            8 -> FakeBroker.Msg("{\"small\":true}", "string", JsonObject(emptyMap()))
            else -> FakeBroker.Msg((if (i % 2 == 1) "\"quoted\\\\\" " else "한글 ").repeat(10_000), "string", obj("""{"headers":{"i":$i}}"""))
        }
        val queues = mutableMapOf("jobs" to MutableList(100, ::big))
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope)
        val result = worker.request("rmq.peek", """{"vhost":"/","queue":"jobs","count":100,"requeue":true}""")
        val size = result.toString().toByteArray(Charsets.UTF_8).size
        assertTrue(size <= 900 * 1024, "answer is $size bytes")
        val messages = result["messages"]!!.jsonArray.map { it.jsonObject }
        assertEquals(100, messages.size)
        assertEquals(JsonPrimitive(100), result["remaining"])
        val small = messages[8]
        assertEquals(JsonPrimitive("{\"small\":true}"), small["payload"])
        assertNull(small["payloadTruncated"])
        assertEquals(99, messages.count { it["payloadTruncated"] == JsonPrimitive(true) })
        assertEquals(JsonPrimitive(queues["jobs"]!![0].payload.length), messages[0]["bytes"], "bytes keeps the original size")
        val first = messages[0]["payload"]!!.jsonPrimitive.content
        assertTrue(first.length > 1000, "the space is shared, not wasted")
        assertTrue(queues["jobs"]!![0].payload.startsWith(first), "a prefix of the original")
        val b64 = messages[7]
        assertEquals(JsonPrimitive("base64"), b64["encoding"])
        assertEquals(0, b64["payload"]!!.jsonPrimitive.content.length % 4, "base64 stays decodable")
        assertTrue(atob(b64["payload"]!!.jsonPrimitive.content).startsWith("xxxx"))
    }

    @Test fun `readOnly refuses redrive and search fetch and sends nothing`() = runTest {
        val queues = mutableMapOf("dlq" to mutableListOf(dead(0)), "src" to mutableListOf())
        val broker = FakeBroker(queues)
        val worker = messageService(broker, backgroundScope, readOnly = true)
        val redrive = worker.refusal("rmq.redrive", """{"vhost":"/","from":"dlq","to":"src","count":"all","stripXDeath":true}""")
        assertEquals("not_permitted", redrive.code)
        val search = worker.refusal("rmq.searchFetch", """{"vhost":"/","queue":"dlq","count":10}""")
        assertEquals("not_permitted", search.code)
        assertEquals(0, broker.calls.count { it.method != "GET" })
        assertEquals(1, queues["dlq"]!!.size)
    }
}
