package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ClusterModelTest {
    private fun arr(s: String) = Json.parseToJsonElement(s).jsonArray
    private val nodes = arr("""[{"name":"rabbit@a"},{"name":"rabbit@b"},{"name":"rabbit@c"}]""")
    private fun q(name: String, leader: String?, online: List<String> = listOf("rabbit@a","rabbit@b","rabbit@c")) = buildJsonObject {
        put("name",name); put("vhost","/shop"); put("type","quorum"); put("leader",leader)
        put("members", JsonArray(listOf("rabbit@a","rabbit@b","rabbit@c").map(::JsonPrimitive)))
        put("online", JsonArray(online.map(::JsonPrimitive)))
    }
    private val balanced = JsonArray(listOf(q("orders.created","rabbit@a"),q("orders.paid","rabbit@b"),q("email.send","rabbit@c")))
    @Test fun counters() {
        val v = clusterView(arr("""[{"name":"rabbit@a","mem_used":12,"mem_limit":20,"disk_free":100,"disk_free_limit":50,"fd_used":4,"fd_total":20,"sockets_used":2,"sockets_total":10,"proc_used":300,"proc_total":1000,"uptime":12345}]"""),
            arr("""[{"name":"orders.created","type":"classic","node":"rabbit@a"},{"name":"email.send","type":"quorum","leader":"rabbit@a","members":["rabbit@a"],"online":["rabbit@a"]}]"""))
        assertEquals(arr("""[{"name":"rabbit@a","running":true,"memUsed":12,"memLimit":20,"memAlarm":false,"diskFree":100,"diskLimit":50,"diskAlarm":false,"fdUsed":4,"fdTotal":20,"socketsUsed":2,"socketsTotal":10,"procUsed":300,"procTotal":1000,"uptimeMs":12345,"partitions":[],"leaders":1,"replicas":0,"classicQueues":1}]"""),v["nodes"])
        assertEquals(JsonArray(emptyList()),v["warnings"])
    }
    @Test fun replicas() {
        // Every member that is not the leader holds a replica; a queue without a leader counts all its members.
        val v = clusterView(nodes, JsonArray(balanced + arr("""[{"name":"jobs","type":"quorum","members":["rabbit@a","rabbit@b"]}]""")))
        assertEquals(listOf(3,3,2), v.getValue("nodes").jsonArray.map { it.jsonObject.getValue("replicas").jsonPrimitive.int })
    }
    @Test fun balanced() {
        val v=clusterView(nodes,balanced)
        assertEquals(listOf(1,1,1),v.getValue("nodes").jsonArray.map { it.jsonObject.getValue("leaders").jsonPrimitive.int })
        assertEquals(JsonArray(emptyList()),v["warnings"])
    }
    @Test fun offline() {
        val online=listOf("rabbit@a","rabbit@c")
        val v=clusterView(arr("""[{"name":"rabbit@a"},{"name":"rabbit@b","running":false},{"name":"rabbit@c"}]"""),JsonArray(listOf(q("orders.created","rabbit@a",online),q("orders.paid",null,online),q("email.send","rabbit@c",online))))
        assertEquals(3,v.getValue("quorum").jsonObject.getValue("underReplicated").jsonArray.size)
        assertEquals(listOf("rabbit@b is not running","3 quorum queues have members offline","1 quorum queue has no leader"),v.getValue("warnings").jsonArray.map { it.jsonPrimitive.content })
    }
    @Test fun alarms() {
        val v=clusterView(arr("""[{"name":"rabbit@a","partitions":["rabbit@b"],"mem_alarm":true,"disk_free_alarm":true}]"""),balanced)
        assertEquals(3,v.getValue("warnings").jsonArray.size)
    }
    @Test fun imbalance() {
        fun kind(qs: List<JsonObject>, ns: JsonArray=nodes)=clusterView(ns,JsonArray(qs)).getValue("imbalance").jsonObject.getValue("kind").jsonPrimitive.content
        val heavy = List(3) { q("orders.$it","rabbit@a") }
        assertEquals("leaders",kind(heavy))
        assertEquals("leaders",kind(heavy.take(2)+q("email.send",null)))
        assertEquals("none",kind(heavy.take(2)))
        assertEquals("none",kind(heavy,JsonArray(nodes.take(1))))
        assertEquals("none",kind(heavy+q("orders.paid","rabbit@b")+q("email.send","rabbit@c")))
    }
    @Test fun absentMetadata() {
        val v=clusterView(nodes,arr("""[{"name":"orders.created","type":"quorum"}]"""))
        assertEquals(Json.parseToJsonElement("""{"total":1,"underReplicated":[],"leaderless":[]}"""),v["quorum"])
        assertEquals(JsonArray(emptyList()),v["warnings"])
    }
}
