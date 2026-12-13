package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.dev.FixtureTransport
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.net.URI

class PoliciesAndLinksTest {
    private fun TestScope.service(transport: HttpTransport, readOnly: Boolean = false, vhost: String = ""): RabbitService {
        val host = TestHost()
        host.settings.set("url", JsonPrimitive("https://broker.example.test"))
        host.settings.set("readOnly", JsonPrimitive(readOnly))
        host.settings.set("vhost", JsonPrimitive(vhost))
        return RabbitService(host, transport, backgroundScope).also {
            ConsoleHandlers.register(it)
            ClusterHandlers.register(it)
        }
    }

    private val target = """{"vhost":"/","name":"orders/ttl #1"}"""
    private val definition = """{"message-ttl":60000,"dead-letter-exchange":"","ha-params":["a","b"],"flag":true}"""
    private val policy = """{"vhost":"/","name":"orders/ttl #1","pattern":"^orders\\.","applyTo":"queues","priority":3,"definition":$definition}"""
    private val path = "/api/policies/%2F/orders%2Fttl%20%231"
    private val writes = mapOf("rmq.putPolicy" to policy, "rmq.deletePolicy" to target)

    @Test fun `policy writes encode both segments and return empty objects`() = runTest {
        val transport = FakeTransport(mapOf("PUT $path" to HttpResponseSpec(201, ""), "DELETE $path" to HttpResponseSpec(204, "")))
        val service = service(transport)
        for ((method, input) in writes) assertEquals(obj("{}"), service.request(method, input))
        assertEquals(listOf("PUT", "DELETE"), transport.requests.map { it.method })
        for (request in transport.requests) assertEquals("https://broker.example.test$path", request.url)
        assertEquals(obj("""{"pattern":"^orders\\.","apply-to":"queues","priority":3,"definition":$definition}"""),
            obj(transport.requests.first().body!!))
        assertNull(transport.requests.last().body)
    }

    @Test fun `admin returns the full editable definition and defaults missing fields`() = runTest {
        val long = buildJsonObject {
            putJsonArray("ha-params") { repeat(80) { add("node-$it") } }
            put("message-ttl", 0)
        }
        val transport = FakeTransport(mapOf("GET /api/policies" to HttpResponseSpec(200,
            """[{"vhost":"/","name":"ttl","definition":$long},{"vhost":"/","name":"empty","definition":null}]""")))
        val rows = service(transport).request("rmq.admin", """{"section":"policies"}""").getValue("rows").jsonArray
        assertEquals(obj("""{"vhost":"/","name":"empty","pattern":"","applyTo":"all","priority":0,"definition":"{}"}"""), rows.first())
        assertEquals(long.toString(), rows.last().jsonObject.getValue("definition").jsonPrimitive.content)
    }

    @Test fun `invalid policy targets and values never reach HTTP`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = service(transport)
        val invalidTarget = listOf("""{"vhost":""}""", """{"vhost":1}""", """{"vhost":"."}""",
            """{"name":"  "}""", """{"name":1}""", """{"name":".."}""")
        val invalidPolicy = listOf("""{"pattern":""}""", """{"pattern":"["}""", """{"pattern":false}""",
            """{"applyTo":"streams"}""", """{"priority":0.5}""", """{"priority":"1"}""", """{"priority":null}""",
            """{"definition":{}}""", """{"definition":null}""", """{"definition":["x"]}""", """{"definition":{" ":0}}""",
            """{"definition":{"x":{}}}""", """{"definition":{"x":[1]}}""", """{"definition":{"x":null}}""",
            """{"definition":{"x":1e999}}""")
        for ((method, input) in writes) {
            val patches = if (method == "rmq.putPolicy") invalidTarget + invalidPolicy else invalidTarget
            for (patch in patches) {
                val body = JsonObject(obj(input) + obj(patch))
                assertEquals("invalid_params", service.refusal(method, body.toString()).code, patch)
            }
            for (field in obj(input).keys) {
                assertEquals("invalid_params", service.refusal(method, JsonObject(obj(input) - field).toString()).code, field)
            }
        }
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `read only profiles refuse both writes before HTTP`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = service(transport, readOnly = true)
        for ((method, input) in writes) {
            val error = service.refusal(method, input)
            assertEquals("not_permitted", error.code)
            assertTrue(error.message!!.contains("readOnly"))
        }
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `denied writes identify both RabbitMQ tags and other failures retain their status`() = runTest {
        for (status in listOf(401, 403, 500)) {
            val response = HttpResponseSpec(status, "{}")
            val service = service(FakeTransport(mapOf("PUT $path" to response, "DELETE $path" to response)))
            for ((method, input) in writes) {
                val error = service.refusal(method, input)
                if (status == 500) {
                    assertEquals("action_failed", error.code)
                    assertTrue(error.message!!.contains("500"))
                } else {
                    assertEquals("not_permitted", error.code)
                    val action = if (method == "rmq.putPolicy") "Save policy" else "Delete policy"
                    assertEquals("$action needs a RabbitMQ user with the policymaker or administrator tag.", error.message)
                }
            }
        }
    }

    @Test fun `read only links fetch both groups concurrently and expose only safe shovel fields`() = runTest {
        val transport = FakeTransport(mapOf(
            "GET /api/shovels" to HttpResponseSpec(200, """[
              {"name":"archive","type":"static","node":"rabbit@a","state":"running","timestamp":"2026-12-11 9:04:00",
               "src_queue":"orders.created","src_uri":"amqp://example:p%40ss@east.test:5672/v?token=private",
               "dest_exchange":"history","dest_exchange_key":"orders.#","dest_uri":"amqps://example:private@west.test/v","reason":"ignored"},
              {"name":"billing","vhost":"/","type":"dynamic","state":"starting","src_exchange":"orders","src_exchange_key":"paid",
               "src_uri":["amqps://example:private@north.test/","amqp://example:private@","amqp://south.test/"],"dest_queue":"payments.capture"},
              {"name":"retry","vhost":"/","state":"terminated","reason":"Timeout on amqps://example:private@east.test",
               "dest_uri":"amqp://example:private@","password":"private"},
              {"name":"copy","type":"static","state":"error","error":"Connection refused password=private","src_exchange":""},
              {"name":"unknown","dest_uri":"amqps://host.test:5671/v"}
            ]"""),
            "GET /api/federation-links" to HttpResponseSpec(200, "[]")
        ))
        val bothStarted = CompletableDeferred<Unit>()
        val service = service(HttpTransport { request ->
            val result = transport.send(request)
            if (transport.requests.size == 2) bothStarted.complete(Unit)
            bothStarted.await()
            result
        }, readOnly = true)
        val result = withTimeout(1000) { service.request("rmq.links", "{}") }
        assertEquals(setOf("GET /api/shovels", "GET /api/federation-links"), transport.requests.map { "${it.method} ${URI.create(it.url).rawPath}" }.toSet())
        assertEquals(obj("""{"available":true,"rows":[
          {"name":"archive","vhost":"","type":"static","state":"running","node":"rabbit@a","timestamp":"2026-12-11 9:04:00",
           "source":"queue orders.created @ east.test","destination":"exchange history (orders.#) @ west.test"},
          {"name":"billing","vhost":"/","type":"dynamic","state":"starting","source":"exchange orders (paid) @ north.test, south.test","destination":"queue payments.capture"},
          {"name":"retry","vhost":"/","type":"dynamic","state":"terminated","reason":"Timeout on [redacted]"},
          {"name":"copy","vhost":"","type":"static","state":"error","reason":"Connection refused [redacted]","source":"exchange (default)"},
          {"name":"unknown","vhost":"","type":"dynamic","state":"unknown","destination":"host.test"}
        ]}"""), result["shovels"])
        assertEquals(obj("""{"available":true,"rows":[]}"""), result["federation"])
    }

    @Test fun `links use the configured or explicit vhost and isolate plugin 404s`() = runTest {
        val transport = FakeTransport(mapOf(
            "GET /api/federation-links/%2F" to HttpResponseSpec(200, """[
              {"upstream":"east","vhost":"/","type":"exchange","exchange":"orders","upstream_exchange":"remote","status":"running",
               "uri":"amqps://example:private@east.test:5671/v?token=private","node":"rabbit@a","timestamp":"2026-12-11 13:00:00"},
              {"upstream":"west","vhost":"/","type":"queue","queue":"jobs","upstream_queue":"incoming","status":"error",
               "uri":"amqp://example:private@","error":"Cannot reach amqp://example:private@west.test"},
              {"upstream":"token=private"}
            ]"""),
            "GET /api/shovels/shop%2Ftest" to HttpResponseSpec(200, "[]")
        ))
        val service = service(transport, readOnly = true, vhost = "/")
        val result = service.request("rmq.links", "{}")
        val unavailable = obj("""{"available":false,"rows":[]}""")
        assertEquals(unavailable, result["shovels"])
        assertEquals(obj("""{"available":true,"rows":[
          {"upstream":"east","vhost":"/","type":"exchange","target":"orders","status":"running","uri":"east.test","node":"rabbit@a","timestamp":"2026-12-11 13:00:00"},
          {"upstream":"west","vhost":"/","type":"queue","target":"jobs","status":"error","error":"Cannot reach [redacted]"},
          {"upstream":"[redacted]","vhost":"","type":"exchange","target":"","status":"unknown"}
        ]}"""), result["federation"])
        val scoped = service.request("rmq.links", """{"vhost":"shop/test"}""")
        assertEquals(obj("""{"available":true,"rows":[]}"""), scoped["shovels"])
        assertEquals(unavailable, scoped["federation"])
        assertEquals(listOf("/api/shovels/%2F", "/api/federation-links/%2F", "/api/shovels/shop%2Ftest", "/api/federation-links/shop%2Ftest"),
            transport.requests.map { URI.create(it.url).rawPath })
    }

    @Test fun `bad link scope is rejected and non 404 errors are scrubbed`() = runTest {
        val denied = """{"reason":"Denied AMQPS://example:private@host.test/"}"""
        val transport = FakeTransport(mapOf(
            "GET /api/shovels" to HttpResponseSpec(400, denied),
            "GET /api/federation-links/%2F" to HttpResponseSpec(403, denied)
        ))
        val service = service(transport, readOnly = true)
        for (bad in listOf("42", "null")) {
            val invalid = service.refusal("rmq.links", """{"vhost":$bad}""")
            assertEquals("invalid_params", invalid.code)
            assertEquals("vhost must be a string.", invalid.message)
        }
        assertTrue(transport.requests.isEmpty())
        val bad = service.refusal("rmq.links", "{}")
        assertTrue(bad.message!!.endsWith("400 Bad Request: Denied [redacted]"))
        val forbidden = service.refusal("rmq.links", """{"vhost":"/"}""")
        assertTrue(forbidden.message!!.endsWith("403 Forbidden: Denied [redacted]"))
    }

    @Test fun `SQS refuses policy and link requests before HTTP`() = runTest {
        val transport = FakeTransport(emptyMap())
        val service = service(transport)
        service.providerFactory = { profile ->
            object : BrokerProvider by RabbitProvider(service.client, profile.config, profile.password) {
                override val kind = SQS
                override val capabilities = SQS_CAPABILITIES
            }
        }
        for ((method, input) in writes + ("rmq.links" to "{}")) {
            val error = service.refusal(method, input)
            assertEquals("invalid_params", error.code)
            assertTrue(error.message!!.contains("not available for SQS profiles"))
        }
        assertTrue(transport.requests.isEmpty())
    }

    @Test fun `fixture policy changes survive reads and are local to a session`() = runTest {
        val session = service(FixtureTransport())
        suspend fun RabbitService.policies() = request("rmq.admin", """{"section":"policies"}""")
            .getValue("rows").jsonArray.map { it.jsonObject }
        val initial = session.policies()
        val orders = initial.single { it["name"] == JsonPrimitive("orders-ttl") }
        val update = JsonObject(orders + ("definition" to obj(definition)))
        session.request("rmq.putPolicy", update.toString())
        session.request("rmq.putPolicy", policy)
        val edited = session.policies()
        assertEquals(initial.size + 1, edited.size)
        assertEquals(JsonPrimitive(definition), edited.single { it["name"] == orders["name"] }["definition"])
        assertTrue(edited.any { it["name"] == obj(target)["name"] })
        session.request("rmq.deletePolicy", target)
        session.request("rmq.deletePolicy", """{"vhost":"/","name":"orders-ttl"}""")
        assertEquals(initial - orders, session.policies())
        assertEquals(initial, service(FixtureTransport()).policies())
    }

    @Test fun `fixture accepts quorum and stream declarations with typed presets`() = runTest {
        val fixture = FixtureTransport()
        val bodies = mutableListOf<JsonObject>()
        val service = service(HttpTransport { request ->
            if (request.method == "PUT") bodies.add(obj(request.body!!))
            fixture.send(request)
        })
        MessageHandlers.register(service)
        for (args in listOf(
            """{"x-queue-type":"quorum","x-message-ttl":60000,"x-delivery-limit":-1,"x-overflow":"reject-publish","x-dead-letter-exchange":"orders.dlx"}""",
            """{"x-queue-type":"stream","x-max-length-bytes":5000000,"x-max-age":"7D","x-stream-max-segment-size-bytes":500000}"""
        )) {
            val response = service.request("rmq.declareQueue", """{"vhost":"/","name":"sample","arguments":$args}""")
            assertEquals(obj("""{"ok":true}"""), response)
            assertEquals(obj("""{"durable":true,"auto_delete":false,"arguments":$args}"""), bodies.last())
        }
    }
}
