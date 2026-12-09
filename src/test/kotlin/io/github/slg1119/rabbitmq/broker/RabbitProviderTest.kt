package io.github.slg1119.rabbitmq.broker

import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class RabbitProviderTest {
    @Test fun `queue detail retains binding keys and source types in the requested vhost`() = runTest {
        val transport = FakeTransport(mapOf(
            "GET /api/queues/%2F/orders" to HttpResponseSpec(200, """{"name":"orders","messages":2}"""),
            "GET /api/queues/%2F/orders/bindings" to HttpResponseSpec(200, """[{"source":"events","properties_key":"key"}]"""),
            "GET /api/exchanges*" to HttpResponseSpec(200, """[{"name":"events","type":"topic","vhost":"/"},{"name":"events","type":"direct","vhost":"other"}]"""),
        ))
        val provider = RabbitProvider(ManagementClient(transport), DEFAULT_CONFIG, "guest")
        val detail = provider.queueDetail("/", "orders").jsonObject
        assertEquals(RABBITMQ, provider.kind)
        assertEquals(RABBIT_CAPABILITIES, provider.capabilities)
        assertEquals(JsonPrimitive(2), detail["messages"])
        assertEquals(JsonPrimitive("key"), detail.getValue("bindings").jsonArray.single().jsonObject["propertiesKey"])
        assertEquals(JsonObject(mapOf("events" to JsonPrimitive("topic"))), detail["sourceTypes"])
    }

    @Test fun `publishing raw properties preserves nested headers`() = runTest {
        val transport = FakeTransport(mapOf("POST /api/exchanges/%2F/amq.default/publish" to HttpResponseSpec(200, """{"routed":true}""")))
        val provider = RabbitProvider(ManagementClient(transport), DEFAULT_CONFIG, "guest")
        val properties = RmqJson.parseToJsonElement("""{"headers":{"nested":{"attempt":1}}}""").jsonObject
        assertTrue(provider.publish(BrokerPublishInput(PublishInput("/", "", "orders", "hello"), rawProperties = properties)).routed)
        assertEquals(properties, RmqJson.parseToJsonElement(transport.requests.single().body!!).jsonObject["properties"])
    }
}
