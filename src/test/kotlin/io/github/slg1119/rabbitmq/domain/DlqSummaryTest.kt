package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class DlqSummaryTest {
    private fun message(s:String)=PeekMessage("{}","string",2,false,"orders.dlx","orders.created",Json.parseToJsonElement(s).jsonObject,0)
    private fun death(reason:String="rejected",count:Int=1,queue:String="orders.created",exchange:String="orders",key:String="created",time:String="\"2026-01-01T00:00:00Z\"")=
        """{"queue":"$queue","exchange":"$exchange","reason":"$reason","routing-keys":["$key"],"count":$count,"time":$time}"""
    private fun deaths(vararg entries:String)=message("""{"headers":{"x-death":[${entries.joinToString(",")}]}}""")
    @Test fun latest() {
        assertEquals(Json.parseToJsonElement("""{"reasons":[{"reason":"rejected","count":1}],"sources":[{"queue":"orders.created","exchange":"orders","routingKeys":["created"],"count":1}],"oldest":1767225600000,"newest":1767225600000,"total":1}"""),summarizeDeaths(listOf(deaths(death()))))
    }
    @Test fun aggregate() {
        val v=summarizeDeaths(listOf(deaths(death(count=4),death("expired",100)),deaths(death("expired",2,key="updated",time="1767225601")),deaths(death("maxlen",3,"email.send","email")),deaths(death("delivery_limit")),deaths(death("custom"))))
        assertEquals(Json.parseToJsonElement("""[{"reason":"rejected","count":4},{"reason":"maxlen","count":3},{"reason":"expired","count":2},{"reason":"delivery_limit","count":1},{"reason":"other","count":1}]"""),v["reasons"])
        assertEquals(Json.parseToJsonElement("""{"queue":"orders.created","exchange":"orders","routingKeys":["created","updated"],"count":8}"""),v.getValue("sources").jsonArray.first())
        assertEquals(JsonPrimitive(11),v["total"])
        assertEquals(JsonPrimitive(1767225601000L),v["newest"])
    }
    @Test fun malformed() {
        assertEquals(summarizeDeaths(emptyList()),summarizeDeaths(listOf(message("{}"),message("""{"headers":null}"""),deaths("null",death()),deaths("\"invalid\""),deaths(death(count=-1)),deaths("""{"count":"3","reason":"expired","queue":"orders.created"}"""),deaths("""{"count":1,"reason":"expired","queue":null}"""))))
    }
    @Test fun fallbackTime() {
        val v=summarizeDeaths(listOf(message("""{"timestamp":1767225602,"headers":{"x-death":[{"queue":"orders.created","reason":"expired","count":1,"time":"invalid","routing-keys":[1,"created"]}]}}""")))
        assertEquals(JsonPrimitive(1767225602000L),v["oldest"])
        assertEquals(JsonPrimitive(1767225602000L),v["newest"])
        assertEquals(Json.parseToJsonElement("""["created"]"""),v.getValue("sources").jsonArray.first().jsonObject["routingKeys"])
    }
    @Test fun previews() {
        val newer=deaths(death(time="1767225700")).copy(payload="{ \"orderId\":\n \"ord_2\" }")
        val v=deathPreviews(listOf(deaths(death("expired")),newer,message("{}"),deaths(death("custom",queue="email.send",time="1767225500"))))
        assertEquals(JsonPrimitive(4),v["sampled"])
        assertEquals(Json.parseToJsonElement("""{"orders.created":2,"email.send":1}"""),v["sourceMatches"])
        val latest=v.getValue("latest").jsonArray
        assertEquals(3,latest.size)
        assertEquals(Json.parseToJsonElement("""{"id":"#2","reason":"rejected","preview":"{ \"orderId\": \"ord_2\" }","time":1767225700000}"""),latest[0])
        assertEquals(JsonPrimitive("other"),latest[2].jsonObject["reason"])
    }
}
