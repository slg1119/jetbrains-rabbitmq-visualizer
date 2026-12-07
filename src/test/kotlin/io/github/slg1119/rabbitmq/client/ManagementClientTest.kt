package io.github.slg1119.rabbitmq.client
import io.github.slg1119.rabbitmq.core.*
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
class ManagementClientTest{
    private val transport=FakeTransport(mapOf("GET /api/overview" to HttpResponseSpec(200,"{}")))
    private val client=ManagementClient(transport)
    private val c=DEFAULT_CONFIG
    private suspend fun error(block:suspend()->Any?):ApiError=runCatching{block()}.exceptionOrNull() as ApiError
    @Test fun `invalid URL`()=runTest{assertNull(error{client.api(c.copy(url="ftp://localhost"),"","GET","/api/overview")}.status)}
    @Test fun `bad path`()=runTest{assertTrue(error{client.api(c,"","GET","/overview")}.message!!.contains("Bad API path"))}
    @Test fun `unreachable`()=runTest{transport.failure=java.io.IOException();assertNull(error{client.api(c,"","GET","/api/overview")}.status)}
    @Test fun `401`()=runTest{transport.routes["GET /api/overview"]=HttpResponseSpec(401,"");assertEquals(401,error{client.api(c,"","GET","/api/overview")}.status)}
    @Test fun `non-2xx reason`()=runTest{transport.routes["GET /api/overview"]=HttpResponseSpec(400,"""{"reason":"invalid"}""");assertTrue(error{client.api(c,"","GET","/api/overview")}.message!!.contains("invalid"))}
    @Test fun `empty body null`()=runTest{transport.routes["GET /api/overview"]=HttpResponseSpec(204,"");assertNull(client.api(c,"","GET","/api/overview"))}
    @Test fun `invalid JSON`()=runTest{transport.routes["GET /api/overview"]=HttpResponseSpec(200,"invalid");assertEquals(200,error{client.api(c,"","GET","/api/overview")}.status)}
    @Test fun `vhost slash encoded`()=runTest{transport.routes["GET /api/queues/%2F/jobs"]=HttpResponseSpec(200,"{}");client.getQueue(c,"","/","jobs");assertTrue(transport.requests.single().url.endsWith("/%2F/jobs"))}
    @Test fun `publish body shape`()=runTest{
        transport.routes["POST /api/exchanges/%2F/amq.default/publish"]=HttpResponseSpec(200,"""{"routed":true}""")
        assertTrue(client.publish(c,"",PublishInput("/","","jobs","hello")).routed)
        val body=RmqJson.parseToJsonElement(transport.requests.single().body!!).jsonObject
        assertEquals(JsonPrimitive("jobs"),body["routing_key"]);assertEquals(JsonPrimitive(2),body["properties"]!!.jsonObject["delivery_mode"])
    }
    @Test fun `get definitions uses GET without body`()=runTest{
        val definitions = """{"queues":[{"name":"orders.created","vhost":"/shop"}]}"""
        transport.routes["GET /api/definitions"]=HttpResponseSpec(200,definitions)
        assertEquals(RmqJson.parseToJsonElement(definitions),client.getDefinitions(c,""))
        assertTrue(transport.requests.single().url.endsWith("/api/definitions"))
        assertEquals("GET",transport.requests.single().method)
        assertNull(transport.requests.single().body)
    }
    @Test fun `getMessages body shape`()=runTest{
        transport.routes["POST /api/queues/%2F/jobs/get"]=HttpResponseSpec(200,"[]")
        client.getMessages(c,"","/","jobs",200)
        val body=RmqJson.parseToJsonElement(transport.requests.single().body!!).jsonObject
        assertEquals(JsonPrimitive(100),body["count"]);assertEquals(JsonPrimitive("ack_requeue_true"),body["ackmode"]);assertEquals(JsonPrimitive(50000),body["truncate"])
    }
}
