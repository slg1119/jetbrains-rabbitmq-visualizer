package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ConsoleModelTest {
    private fun obj(s:String)=RmqJson.parseToJsonElement(s).jsonObject
    @Test fun `normalizes monitoring rows and missing counters`() {
        assertEquals("localhost:5672",connectionRow(obj("""{"peer_host":"localhost","peer_port":5672,"client_properties":{"product":"client"}}"""))["peer"]!!.jsonPrimitive.content)
        assertEquals("client",connectionRow(obj("""{"client_properties":{"product":"client"}}"""))["client"]!!.jsonPrimitive.content)
        assertEquals(JsonPrimitive(1.5),channelRow(obj("""{"message_stats":{"publish_details":{"rate":1.5}}}"""))["publishRate"])
        assertEquals(JsonPrimitive(0),channelRow(obj("{}"))["unacked"])
        assertEquals(JsonPrimitive(""),exchangeRow(obj("""{"name":"","durable":true}"""))["name"])
        assertEquals(JsonPrimitive(true),exchangeRow(obj("""{"durable":true}"""))["durable"])
        assertEquals(JsonPrimitive(12),vhostRow(obj("""{"messages":12}"""))["messages"])
    }
    @Test fun `normalizes consumer and binding details`() {
        val q=queueDetail(obj("""{"name":"jobs","consumer_details":[{"consumer_tag":"tag","channel_details":{"name":"ch"},"ack_required":true,"prefetch_count":4}],"message_stats":{"ack_details":{"rate":2}}}"""), listOf(obj("""{"source":"ex","routing_key":"jobs"}""")))
        val consumer=q["consumerList"]!!.jsonArray[0].jsonObject
        assertEquals(JsonPrimitive("ch"),consumer["channel"])
        assertEquals(JsonPrimitive(4),consumer["prefetch"])
        assertEquals(JsonPrimitive(2),q["ackRate"])
        assertEquals(JsonPrimitive("jobs"),q["bindings"]!!.jsonArray[0].jsonObject["routingKey"])
        assertEquals(JsonArray(emptyList()),exchangeDetail(obj("{}"),emptyList())["bindings"])
    }
}
