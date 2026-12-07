package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.DisplayName

class TopologyModelTest {
    private fun q(name:String,dlx:String?=null,rk:String?=null,msg:Long=0,cons:Long=0)=TopoQueue(name,"/",msg,cons,dlx,rk)
    private fun x(name:String,type:String="direct")=TopoExchange(name,"/",type,false)
    private fun b(source:String,dest:String,rk:String,type:String="queue")=TopoBinding("/",source,dest,type,rk)
    private fun topo()=Topology(null,listOf(x(""),x("events","topic"),x("fan","fanout"),x("dlx"),x("amq.direct")),listOf(b("","jobs","jobs"),b("","jobs.dlq","jobs.dlq"),b("","emails","emails"),b("events","jobs","job.*"),b("events","emails","mail.#"),b("events","fan","all.#","exchange"),b("fan","audit",""),b("fan","emails",""),b("dlx","emails.dlq","emails")),listOf(q("jobs","","jobs.dlq",5,2),q("jobs.dlq",msg=3),q("emails","dlx","emails",1,1),q("emails.dlq"),q("audit",cons=1)),1)
    private fun List<TopoItem>?.labels()=orEmpty().map{it.label}
    private fun List<TopoItem>.findLabel(label:String):TopoItem? {
        for (item in this) { if(item.label==label)return item; item.children?.findLabel(label)?.let{return it} }
        return null
    }
    @Test fun `normalizes queues with dead-letter arguments and drops what is not there`() {
        val raw=RmqJson.parseToJsonElement("""[{"name":"jobs","vhost":"/","messages":5,"consumers":2,"arguments":{"x-dead-letter-exchange":"","x-dead-letter-routing-key":"jobs.dlq"}},{"name":"jobs.dlq"}]""")
        val bindings=RmqJson.parseToJsonElement("""[{"destination":"fan","destination_type":"exchange"}]""")
        val t=normalizeTopology(null,bindings,raw,null,1)
        assertEquals(RmqJson.parseToJsonElement("""{"name":"jobs","vhost":"/","messages":5,"consumers":2,"dlx":"","dlxRoutingKey":"jobs.dlq"}"""),t["queues"]!!.jsonArray[0])
        assertEquals(JsonNull,t["queues"]!!.jsonArray[1].jsonObject["dlx"])
        val domain=normalizeTopology(buildJsonObject { put("queues",raw); put("bindings",bindings) },null,1)
        assertEquals(TopoQueue("jobs","/",5,2,"","jobs.dlq"),domain.queues[0])
        assertNull(domain.queues[1].dlx)
        assertEquals(JsonPrimitive("exchange"),t["bindings"]!!.jsonArray[0].jsonObject["destinationType"])
        assertEquals(RmqJson.parseToJsonElement("""{"vhost":"/","exchanges":[],"bindings":[],"queues":[],"fetchedAt":2}"""),normalizeTopology(null,JsonPrimitive("x"),RmqJson.parseToJsonElement("""[{"arguments":[]}]"""),"/",2))
    }
    @Test @DisplayName("topic matching follows AMQP * and # rules") fun `topic matching follows AMQP star and hash rules`() {
        assertTrue(topicMatches("job.*","job.created")); assertFalse(topicMatches("job.*","job.a.b"))
        assertTrue(topicMatches("mail.#","mail")); assertTrue(topicMatches("mail.#","mail.a.b")); assertTrue(topicMatches("#.end","a.b.end")); assertTrue(topicMatches("#","")); assertFalse(topicMatches("a.*.c","a.c"))
    }
    @Test @DisplayName("routing tree: exchange → routing key → destinations with counts; default exchange hidden") fun `routing tree  exchange → routing key → destinations with counts  default exchange hidden`() {
        val tree=routingTree(topo())
        assertEquals(listOf("(AMQP default)","amq.direct","dlx","events","fan"),tree.items.labels())
        assertNull(tree.items[0].children); assertTrue(tree.items[0].description!!.contains("3 implicit bindings hidden"))
        val events=tree.items.findLabel("events")!!
        assertTrue(events.description!!.contains("topic · 3 bindings")); assertEquals(listOf("all.#","job.*","mail.#"),events.children.labels())
        val jobs=events.children!!.findLabel("job.*")!!.children!![0]
        assertEquals("jobs",jobs.label); assertEquals("5 msgs · 2 consumers",jobs.description); assertEquals(Target("queue","/","jobs"),tree.targets[jobs.key])
        val fan=events.children.findLabel("all.#")!!.children!![0]
        assertEquals(Target("exchange","/","fan"),tree.targets[fan.key])
        assertEquals(2,tree.items.findLabel("(any routing key)")!!.children!!.size)
        assertEquals(Target("exchange","/","events"),tree.targets[events.key])
        fun keys(items:List<TopoItem>):List<String> = items.flatMap{listOf(it.key)+keys(it.children.orEmpty())}
        val keys=keys(tree.items); assertEquals(keys.size,keys.toSet().size); assertEquals(keys.size,tree.count)
    }
    @Test @DisplayName("routing tree: the switch shows the default exchange with its implicit bindings") fun `routing tree  the switch shows the default exchange with its implicit bindings`() {
        val tree=routingTree(topo(),showDefault=true)
        val def=tree.items[0]; assertEquals("(AMQP default)",def.label); assertEquals(listOf("emails","jobs","jobs.dlq"),def.children.labels()); assertEquals(Target("exchange","/",""),tree.targets[def.key])
    }
    @Test fun `routing tree filter narrows by exchange, routing key or destination name`() {
        val t=topo()
        assertEquals(listOf("fan"),routingTree(t,"audit").items.labels())
        val byExchange=routingTree(t,"EVENTS"); assertEquals(listOf("events"),byExchange.items.labels()); assertEquals(3,byExchange.items[0].children!!.size)
        val byKey=routingTree(t,"mail."); assertEquals(listOf("events"),byKey.items.labels()); assertTrue(byKey.items[0].description!!.contains("1 shown")); assertTrue(byKey.items[0].key in byKey.parents)
        assertTrue(routingTree(t,"nothing-here").items.isEmpty()); assertEquals(listOf("(AMQP default)"),routingTree(t,"amqp default").items.labels())
    }
    @Test fun `dead-letter chains resolve the DLX (default and named) to the DLQ with its message count`() {
        val tree=deadLetterTree(topo()); assertEquals(2,tree.chains); assertEquals(listOf("emails","jobs"),tree.items.labels())
        val hop=tree.items[1].children!![0]; assertEquals("→ (AMQP default)",hop.label); assertEquals("key jobs.dlq",hop.description)
        val dlq=hop.children!![0]; assertEquals("jobs.dlq",dlq.label); assertTrue(dlq.description!!.startsWith("⚠ DLQ · 3 msgs waiting")); assertEquals("warning",dlq.icon); assertEquals(Target("queue","/","jobs.dlq"),tree.targets[dlq.key])
        val e=tree.items[0].children!![0]; assertEquals("emails.dlq",e.children!![0].label); assertEquals("database",e.children[0].icon); assertEquals(Target("exchange","/","dlx"),tree.targets[e.key]); assertEquals(listOf(LoadedQueue("/","jobs.dlq",3)),tree.loaded)
    }
    @Test fun `dead-letter chains follow onward hops and stop at cycles`() {
        val t=Topology(null,listOf(x("")),emptyList(),listOf(q("a","","b"),q("b","","c",4),q("c","","a"),q("self","","self",1)),0)
        val tree=deadLetterTree(t); val a=tree.items.first{it.label=="a"}
        val b=a.children!![0].children!![0]; assertEquals("b",b.label)
        val c=b.children!![0].children!![0]; assertEquals("c",c.label)
        val back=c.children!![0].children!![0]; assertEquals("a",back.label); assertEquals("refresh",back.icon); assertTrue(back.description!!.contains("cycle")); assertNull(back.children)
        assertTrue(tree.items.first{it.label=="self"}.children!![0].children!![0].description!!.contains("cycle"))
        assertEquals(listOf("b","self"),tree.loaded.map{it.name}); assertEquals(listOf("a","b","c"),deadLetterTree(t,"c").items.labels())
    }
    @Test fun `dead-letter chains explain missing targets and the original routing key`() {
        val t=Topology(null,listOf(x(""),x("topic.dlx","topic")),listOf(b("topic.dlx","dead.all","#"),b("topic.dlx","dead.jobs","jobs.*")),listOf(q("gone","nope"),q("orig",""),q("lost","","missing.dlq"),q("topical","topic.dlx","jobs.x"),q("anykey","topic.dlx"),q("dead.all"),q("dead.jobs",msg=2)),0)
        val tree=deadLetterTree(t)
        fun child(name:String)=tree.items.first{it.label==name}.children!![0]
        assertTrue(child("gone").children!![0].label.contains("does not exist"))
        assertTrue(child("orig").children!![0].label.contains("original routing key")); assertEquals("original routing key",child("orig").description)
        assertTrue(child("lost").children!![0].description!!.contains("not found")); assertEquals(listOf("dead.all","dead.jobs"),child("topical").children.labels())
        val possible=child("anykey").children!!; assertEquals(2,possible.size); assertTrue(possible.all{it.description!!.contains("if the key matches")})
    }
    @Test fun `route follows exchange-to-exchange bindings without looping`() {
        val t=Topology(null,listOf(x("a","fanout"),x("b","fanout")),listOf(b("a","b","","exchange"),b("b","a","","exchange"),b("b","q1","")),listOf(q("q1")),0)
        val r=route(indexTopology(t),"/","a","k"); assertEquals(listOf("q1"),r.deliveries.map{it.name}); assertFalse(r.missingExchange)
    }
    @Test fun `trees stop at the item cap and say so`() {
        val qs=(0 until 900).map{q("q$it")}
        val t=Topology(null,listOf(x("big","fanout")),qs.map{b("big",it.name,"k"+it.name)},qs,0)
        val tree=routingTree(t); assertTrue(tree.truncated); assertTrue(tree.count<=MAX_TREE_ITEMS)
    }
}
