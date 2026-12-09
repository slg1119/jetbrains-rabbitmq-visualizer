package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.coroutines.test.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.DisplayName

class ConsoleHandlersTest {
    @Test fun `topology refuses a provider without that capability before making HTTP calls`() = runTest {
        val transport = broker()
        val service = service(backgroundScope, transport)
        service.providerFactory = { profile ->
            object : BrokerProvider by RabbitProvider(service.client, profile.config, profile.password) {
                override val kind = SQS
                override val capabilities = SQS_CAPABILITIES
            }
        }
        val e = error { service.request("topology") }
        assertEquals("invalid_params", e.code)
        assertEquals("Topology is not available for SQS profiles.", e.message)
        assertTrue(transport.requests.isEmpty())
    }

    private fun json(s:String)=RmqJson.parseToJsonElement(s)
    private fun broker(vararg routes:Pair<String,String>)=FakeTransport(routes.associate { (path,body)->"GET $path" to HttpResponseSpec(200,body) })
    private fun service(scope:CoroutineScope,transport:FakeTransport)=RabbitService(TestHost(),transport,scope).also { ConsoleHandlers.register(it) }
    private suspend fun RabbitService.request(name:String,body:String="{}")=registry.dispatch("rmq.$name",json(body)).jsonObject
    private suspend fun error(block:suspend ()->Unit):RpcError {
        try { block(); fail<Unit>("Expected RpcError") } catch(e:RpcError){return e}
        throw AssertionError("Expected RpcError")
    }
    @Test @DisplayName("rmq.topology reads exchanges, bindings and queues with dead-letter arguments, GET only") fun `rmq topology reads exchanges, bindings and queues with dead-letter arguments, GET only`()=runTest{
        val exchanges="""[{"name":"","vhost":"/","type":"direct"},{"name":"events","vhost":"/","type":"topic","internal":false}]"""
        val bindings="""[{"source":"events","vhost":"/","destination":"jobs","destination_type":"queue","routing_key":"job.*"}]"""
        val queues="""[{"name":"jobs","vhost":"/","messages":4,"consumers":1,"arguments":{"x-dead-letter-exchange":"","x-dead-letter-routing-key":"jobs.dlq"}},{"name":"jobs.dlq","vhost":"/","messages":2,"consumers":0}]"""
        val b=broker("/api/exchanges*" to exchanges,"/api/bindings*" to bindings,"/api/queues*" to queues)
        val s=service(backgroundScope,b); val t=s.request("topology")
        assertEquals(JsonNull,t["vhost"]); assertEquals(2,t["exchanges"]!!.jsonArray.size)
        assertEquals(json("""[{"vhost":"/","source":"events","destination":"jobs","destinationType":"queue","routingKey":"job.*"}]"""),t["bindings"])
        assertEquals(json("""{"name":"jobs","vhost":"/","messages":4,"consumers":1,"dlx":"","dlxRoutingKey":"jobs.dlq"}"""),t["queues"]!!.jsonArray[0])
        assertTrue(b.requests.any{it.url.endsWith("/api/queues?columns=name,vhost,arguments,messages,consumers")})
        assertTrue(b.requests.any{it.url.contains("/api/bindings?")})
        assertEquals(JsonPrimitive("/"),s.request("topology","""{"vhost":"/"}""")["vhost"])
        assertTrue(b.requests.any{it.url.contains("/api/bindings/%2F?")}); assertTrue(b.requests.any{it.url.contains("/api/exchanges/%2F?")})
        assertEquals("invalid_params",error{s.request("topology","""{"vhost":3}""")}.code)
        assertTrue(b.requests.all{it.method=="GET"})
    }
    @Test @DisplayName("rmq.admin users never returns password hashes, even if the broker sends them") fun `rmq admin users never returns password hashes, even if the broker sends them`()=runTest{
        val b=broker("/api/users*" to """[{"name":"guest","tags":["administrator"],"password_hash":"fictional-hash-a","hashing_algorithm":"rabbit_password_hashing_sha256","limits":{}},{"name":"app","tags":"monitoring,management","password_hash":"fictional-hash-b"}]""")
        val r=service(backgroundScope,b).request("admin","""{"section":"users"}""")
        assertEquals(json("""{"section":"users","rows":[{"name":"app","tags":"monitoring,management"},{"name":"guest","tags":"administrator"}]}"""),r)
        assertFalse(r.toString().contains("fictional-hash")); assertFalse(r.toString().contains("password"))
        assertTrue(b.requests.single().url.endsWith("?columns=name,tags"))
    }
    @Test @DisplayName("rmq.admin answers denied on 401 and 403 instead of failing") fun `rmq admin answers denied on 401 and 403 instead of failing`()=runTest{
        val b=FakeTransport(mapOf("GET /api/policies" to HttpResponseSpec(401,"{}"),"GET /api/permissions" to HttpResponseSpec(403,"{}")))
        val s=service(backgroundScope,b)
        val policies=s.request("admin","""{"section":"policies"}""")
        assertEquals(JsonPrimitive("policies"),policies["section"]); assertEquals(JsonArray(emptyList()),policies["rows"])
        assertTrue(policies["denied"]!!.jsonPrimitive.content.contains("401"))
        assertTrue(s.request("admin","""{"section":"permissions"}""")["denied"]!!.jsonPrimitive.content.contains("403"))
        assertEquals("invalid_params",error{s.request("admin","""{"section":"delete-everything"}""")}.code)
        assertTrue(b.requests.all{it.method=="GET"})
    }
    @Test @DisplayName("rmq.admin sections normalize vhosts, permissions, policies, feature flags and node info") fun `rmq admin sections normalize vhosts, permissions, policies, feature flags and node info`()=runTest{
        val b=broker(
            "/api/vhosts*" to """[{"name":"/","messages":7,"messages_ready":5,"messages_unacknowledged":2,"tracing":false,"metadata":{"default_queue_type":"quorum"}}]""",
            "/api/permissions" to """[{"user":"guest","vhost":"/","configure":".*","write":".*","read":"^amq"}]""",
            "/api/policies" to """[{"name":"ttl","vhost":"/","pattern":"^tmp","apply-to":"queues","priority":1,"definition":{"message-ttl":60000}}]""",
            "/api/feature-flags*" to """[{"name":"quorum_queue","state":"enabled","stability":"required","desc":"Quorum queues"}]""",
            "/api/overview*" to """{"cluster_name":"rabbit@local","node":"rabbit@local","rabbitmq_version":"4.2.9","erlang_version":"27.3","management_version":"4.2.9"}""",
            "/api/nodes*" to """[{"name":"rabbit@local","running":true,"uptime":90061000,"enabled_plugins":["rabbitmq_prometheus","rabbitmq_management"],"applications":[{"name":"rabbitmq_management","version":"4.2.9"},{"name":"rabbitmq_prometheus","version":"4.2.9"}]}]"""
        )
        val s=service(backgroundScope,b)
        suspend fun section(name:String)=s.request("admin","""{"section":"$name"}""")
        assertEquals(json("""[{"name":"/","messages":7,"ready":5,"unacked":2,"tracing":false,"defaultQueueType":"quorum"}]"""),section("vhosts")["rows"])
        assertEquals(json("""[{"user":"guest","vhost":"/","configure":".*","write":".*","read":"^amq"}]"""),section("permissions")["rows"])
        assertEquals(json("""[{"name":"ttl","vhost":"/","pattern":"^tmp","applyTo":"queues","priority":1,"definition":"{\"message-ttl\":60000}"}]"""),section("policies")["rows"])
        assertEquals(json("""[{"name":"quorum_queue","state":"enabled","stability":"required","description":"Quorum queues"}]"""),section("featureFlags")["rows"])
        val node=section("node")
        assertEquals(json("""[{"name":"rabbitmq_management","version":"4.2.9"},{"name":"rabbitmq_prometheus","version":"4.2.9"}]"""),node["rows"])
        val info=node["info"]!!.jsonArray.associate { it.jsonObject["label"]!!.jsonPrimitive.content to it.jsonObject["value"]!!.jsonPrimitive.content }
        assertEquals("4.2.9",info["RabbitMQ"]); assertEquals("27.3",info["Erlang"]); assertEquals("1d 1h 1m",info["Uptime"]); assertEquals("yes",info["Running"])
        assertTrue(b.requests.all{it.method=="GET"})
    }
    @Test fun `rmq list success and API error`()=runTest{
        val b=broker("/api/connections*" to """[{"name":"example"}]""","/api/channels*" to """[{"name":"example"}]""","/api/exchanges*" to """[{"name":"example"}]""","/api/vhosts*" to """[{"name":"example"}]""")
        val s=service(backgroundScope,b)
        for(kind in listOf("connections","channels","exchanges","vhosts")){
            val r=s.request("list","""{"kind":"$kind"}""")
            assertEquals(JsonPrimitive(kind),r["kind"]); assertEquals(JsonPrimitive("example"),r["rows"]!!.jsonArray[0].jsonObject["name"])
        }
        b.routes["GET /api/connections*"]=HttpResponseSpec(500,"{}")
        assertEquals("action_failed",error{s.request("list","""{"kind":"connections"}""")}.code)
    }
    @Test fun `rmq queue success and API error`()=runTest{
        val b=broker("/api/queues/%2F/jobs" to """{"name":"jobs","messages":2}""","/api/queues/%2F/jobs/bindings" to "[]")
        val s=service(backgroundScope,b); val input="""{"vhost":"/","name":"jobs"}"""
        assertEquals(JsonPrimitive(2),s.request("queue",input)["messages"])
        b.routes["GET /api/queues/%2F/jobs"]=HttpResponseSpec(404,"{}")
        assertEquals("invalid_params",error{s.request("queue",input)}.code)
    }
    @Test fun `rmq exchange success and API error`()=runTest{
        val b=broker("/api/exchanges/%2F/amq.default" to """{"name":"","type":"direct"}""","/api/exchanges/%2F/amq.default/bindings/source" to "[]")
        val s=service(backgroundScope,b); val input="""{"vhost":"/","name":""}"""
        assertEquals(JsonPrimitive("direct"),s.request("exchange",input)["type"])
        b.routes["GET /api/exchanges/%2F/amq.default"]=HttpResponseSpec(500,"{}")
        assertEquals("action_failed",error{s.request("exchange",input)}.code)
    }
    @Test fun `queue and exchange return exact properties key`()=runTest{
        val binding="""[{"source":"events","destination":"jobs","destination_type":"queue","routing_key":"","properties_key":"~encoded/key"}]"""
        val b=broker("/api/queues/%2F/jobs" to """{"name":"jobs"}""",
            "/api/queues/%2F/jobs/bindings" to binding,
            "/api/exchanges/%2F/events" to """{"name":"events"}""",
            "/api/exchanges/%2F/events/bindings/source" to binding,
            "/api/exchanges?*" to "[]")
        val s=service(backgroundScope,b)
        for ((method,name) in listOf("queue" to "jobs","exchange" to "events")) {
            val row=s.request(method,"""{"vhost":"/","name":"$name"}""")["bindings"]!!.jsonArray.single().jsonObject
            assertEquals(JsonPrimitive("~encoded/key"),row["propertiesKey"])
        }
    }
    @Test fun `rmq topology API error`()=runTest{
        val b=broker("/api/exchanges*" to "[]","/api/queues*" to "[]")
        b.routes["GET /api/bindings*"]=HttpResponseSpec(500,"{}")
        assertEquals("action_failed",error{service(backgroundScope,b).request("topology")}.code)
    }
    @Test fun `rmq admin API error`()=runTest{
        val b=FakeTransport(mapOf("GET /api/users*" to HttpResponseSpec(500,"{}")))
        assertEquals("action_failed",error{service(backgroundScope,b).request("admin","""{"section":"users"}""")}.code)
    }
}
