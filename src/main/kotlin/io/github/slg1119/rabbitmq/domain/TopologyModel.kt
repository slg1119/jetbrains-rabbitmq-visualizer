package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*

fun normalizeTopology(exchanges: JsonElement?, bindings: JsonElement?, queues: JsonElement?, vhost: String?, now: Long): JsonObject =
    buildJsonObject {
        put("vhost", vhost?.let(::JsonPrimitive) ?: JsonNull)
        put("exchanges", JsonArray(consoleArray(exchanges).map {
            val e = consoleObject(it)
            buildJsonObject {
                put("name", consoleString(e["name"])); put("vhost", consoleString(e["vhost"]))
                put("type", consoleString(e["type"]).ifEmpty { "direct" }); put("internal", consoleBool(e["internal"]))
            }
        }))
        put("bindings", JsonArray(consoleArray(bindings).mapNotNull {
            val b = consoleObject(it)
            val destination = consoleString(b["destination"])
            if (destination.isEmpty()) null else buildJsonObject {
                put("vhost", consoleString(b["vhost"])); put("source", consoleString(b["source"]))
                put("destination", destination); put("destinationType", if (consoleString(b["destination_type"]) == "exchange") "exchange" else "queue")
                put("routingKey", consoleString(b["routing_key"]))
            }
        }))
        put("queues", JsonArray(consoleArray(queues).mapNotNull {
            val q = consoleObject(it)
            val name = consoleString(q["name"])
            val args = consoleObject(q["arguments"])
            if (name.isEmpty()) null else buildJsonObject {
                put("name", name); put("vhost", consoleString(q["vhost"]))
                put("messages", consoleNumber(q["messages"])); put("consumers", consoleNumber(q["consumers"]))
                put("dlx", args["x-dead-letter-exchange"]?.let { it as? JsonPrimitive }?.takeIf { it.isString } ?: JsonNull)
                put("dlxRoutingKey", args["x-dead-letter-routing-key"]?.let { it as? JsonPrimitive }?.takeIf { it.isString } ?: JsonNull)
            }
        }))
        put("fetchedAt", now)
    }

/** Domain form of the same normalization for rendering or local route analysis. */
fun normalizeTopology(raw: JsonObject, vhost: String?, now: Long): Topology {
    val normalized = normalizeTopology(raw["exchanges"], raw["bindings"], raw["queues"], vhost, now)
    return Topology(
        vhost,
        normalized.getValue("exchanges").jsonArray.map { value ->
            val e = value.jsonObject
            TopoExchange(consoleString(e["name"]), consoleString(e["vhost"]), consoleString(e["type"]), consoleBool(e["internal"]))
        },
        normalized.getValue("bindings").jsonArray.map { value ->
            val b = value.jsonObject
            TopoBinding(consoleString(b["vhost"]), consoleString(b["source"]), consoleString(b["destination"]), consoleString(b["destinationType"]), consoleString(b["routingKey"]))
        },
        normalized.getValue("queues").jsonArray.map { value ->
            val q = value.jsonObject
            TopoQueue(consoleString(q["name"]), consoleString(q["vhost"]),
                consoleNumber(q["messages"]).double.toLong(), consoleNumber(q["consumers"]).double.toLong(),
                q["dlx"]?.jsonPrimitive?.contentOrNull, q["dlxRoutingKey"]?.jsonPrimitive?.contentOrNull)
        },
        now
    )
}

const val MAX_TREE_ITEMS = 1500
const val MAX_DLX_DEPTH = 8
const val DEFAULT_EXCHANGE_LABEL = "(AMQP default)"
fun exchangeLabel(name: String) = name.ifEmpty { DEFAULT_EXCHANGE_LABEL }

fun topicMatches(pattern: String, key: String): Boolean {
    val p = pattern.split('.'); val k = key.split('.')
    val memo = mutableMapOf<Pair<Int,Int>,Boolean>()
    fun at(i: Int,j: Int): Boolean = memo.getOrPut(i to j) {
        when {
            i == p.size -> j == k.size
            p[i] == "#" -> at(i+1,j) || (j < k.size && at(i,j+1))
            else -> j < k.size && (p[i] == "*" || p[i] == k[j]) && at(i+1,j+1)
        }
    }
    return at(0,0)
}

data class TopoExchange(val name:String,val vhost:String,val type:String,val internal:Boolean)
data class TopoBinding(val vhost:String,val source:String,val destination:String,val destinationType:String,val routingKey:String)
data class TopoQueue(val name:String,val vhost:String,val messages:Long,val consumers:Long,val dlx:String?,val dlxRoutingKey:String?)
data class Topology(val vhost:String?,val exchanges:List<TopoExchange>,val bindings:List<TopoBinding>,val queues:List<TopoQueue>,val fetchedAt:Long)
data class Target(val kind:String,val vhost:String,val name:String)
data class TopoItem(val key:String,val label:String,val description:String?=null,val icon:String?=null,val children:List<TopoItem>?=null)
data class TopoTree(val items:List<TopoItem>,val targets:Map<String,Target>,val parents:List<String>,val count:Int,val truncated:Boolean)
data class LoadedQueue(val vhost:String,val name:String,val messages:Long)
data class DeadLetterTree(val items:List<TopoItem>,val targets:Map<String,Target>,val parents:List<String>,val count:Int,val truncated:Boolean,val chains:Int,val loaded:List<LoadedQueue>)
class TopoIndex(t:Topology) {
    private val queues=t.queues.associateBy { it.vhost to it.name }
    private val exchanges=t.exchanges.associateBy { it.vhost to it.name }
    private val bindings=t.bindings.groupBy { it.vhost to it.source }
    fun queue(vhost:String,name:String)=queues[vhost to name]
    fun exchange(vhost:String,name:String)=exchanges[vhost to name]
    fun from(vhost:String,source:String)=bindings[vhost to source].orEmpty()
}
fun indexTopology(t:Topology)=TopoIndex(t)
data class Delivery(val name:String,val queue:TopoQueue?,var possible:Boolean)
data class RouteResult(val deliveries:MutableList<Delivery> = mutableListOf(),var missingExchange:Boolean=false,var unknownKey:Boolean=false)
fun route(ix:TopoIndex,vhost:String,exchange:String,routingKey:String?):RouteResult {
    val out=RouteResult()
    val seen=mutableSetOf<String>()
    fun add(name:String,possible:Boolean) {
        val known=out.deliveries.find { it.name==name }
        if(known!=null) known.possible=known.possible && possible
        else out.deliveries.add(Delivery(name,ix.queue(vhost,name),possible))
    }
    fun walk(ex:String,possible:Boolean,top:Boolean) {
        if(!seen.add(ex)) return
        if(ex.isEmpty()) {
            if(routingKey==null) out.unknownKey=true else add(routingKey,possible)
            return
        }
        val e=ix.exchange(vhost,ex)
        if(e==null) { if(top) out.missingExchange=true; return }
        for(b in ix.from(vhost,ex)) {
            var maybe=possible
            val match=when {
                e.type=="fanout" -> true
                routingKey==null -> { maybe=true; out.unknownKey=true; true }
                e.type=="direct" -> b.routingKey==routingKey
                e.type=="topic" -> topicMatches(b.routingKey,routingKey)
                else -> { maybe=true; true }
            }
            if(match) {
                if(b.destinationType=="exchange") walk(b.destination,maybe,false)
                else add(b.destination,maybe)
            }
        }
    }
    walk(exchange,false,true)
    return out
}
private fun plural(n:Long,one:String,many:String=one+"s")="$n ${if(n==1L)one else many}"
private fun stats(q:TopoQueue)="${plural(q.messages,"msg")} · ${plural(q.consumers,"consumer")}"
private fun key(vararg parts:Any)=JsonArray(parts.map { if(it is Number) JsonPrimitive(it) else JsonPrimitive(it.toString()) }).toString()
private class Builder {
    val targets=linkedMapOf<String,Target>()
    val parents=mutableListOf<String>()
    var count=0
    var truncated=false
    fun room():Boolean {
        if(count>=MAX_TREE_ITEMS){truncated=true;return false}
        count++
        return true
    }
    fun item(key:String,label:String,description:String,icon:String,children:List<TopoItem> = emptyList(),target:Target?=null):TopoItem {
        if(target!=null) targets[key]=target
        if(children.isNotEmpty()) parents.add(key)
        return TopoItem(key,label,description,icon,children.takeIf { it.isNotEmpty() })
    }
}
fun routingTree(t:Topology,filter:String="",showDefault:Boolean=false):TopoTree {
    val term=filter.trim().lowercase()
    fun has(s:String)=s.lowercase().contains(term)
    val ix=indexTopology(t)
    val multi=t.exchanges.map { it.vhost }.distinct().size>1
    val b=Builder()
    val items=mutableListOf<TopoItem>()
    for(e in t.exchanges.sortedWith(compareBy({it.vhost},{it.name}))) {
        val label=exchangeLabel(e.name)
        val xKey=key("x",e.vhost,e.name)
        val target=Target("exchange",e.vhost,e.name)
        val all=ix.from(e.vhost,e.name)
        val head=listOf(if(multi)e.vhost else "",e.type,if(e.internal)"internal" else "").filter { it.isNotEmpty() }
        if(e.name.isEmpty() && !showDefault) {
            if(has(label)&&b.room()) items.add(b.item(xKey,label,(head+"${plural(all.size.toLong(),"implicit binding")} hidden").joinToString(" · "),"branch",target=target))
            continue
        }
        val nameHit=has(label)
        val shown=if(nameHit)all else all.filter { has(it.routingKey)||has(it.destination) }
        if(!nameHit&&shown.isEmpty())continue
        if(!b.room())break
        val keys=mutableListOf<TopoItem>()
        for((rk,list) in shown.groupBy { it.routingKey }.toSortedMap()) {
            if(!b.room())break
            val dests=mutableListOf<TopoItem>()
            var messages=0L
            for((i,x) in list.sortedWith(compareBy({it.destinationType},{it.destination})).withIndex()) {
                if(!b.room())break
                val dKey=key("d",e.vhost,e.name,rk,x.destinationType,x.destination,i)
                if(x.destinationType=="exchange") {
                    val dx=ix.exchange(e.vhost,x.destination)
                    dests.add(b.item(dKey,x.destination,"exchange"+(dx?.let{" · "+it.type}?:""),"branch",target=Target("exchange",e.vhost,x.destination)))
                } else {
                    val q=ix.queue(e.vhost,x.destination)
                    messages+=q?.messages?:0
                    dests.add(b.item(dKey,x.destination,q?.let(::stats)?:"queue not found","database",target=Target("queue",e.vhost,x.destination)))
                }
            }
            val rkLabel=if(rk.isNotEmpty())rk else if(e.type in listOf("fanout","headers"))"(any routing key)" else "(empty routing key)"
            keys.add(b.item(key("r",e.vhost,e.name,rk),rkLabel,plural(list.size.toLong(),"destination")+(if(messages!=0L)" · "+plural(messages,"msg") else ""),"link",dests))
        }
        val description=(head+plural(all.size.toLong(),"binding")+(if(shown.size<all.size)"${shown.size} shown" else "")).filter{it.isNotEmpty()}.joinToString(" · ")
        items.add(b.item(xKey,label,description,"branch",keys,target))
    }
    return TopoTree(items,b.targets,b.parents,b.count,b.truncated)
}
fun deadLetterTree(t:Topology,filter:String=""):DeadLetterTree {
    val term=filter.trim().lowercase()
    val ix=indexTopology(t)
    val multi=t.queues.map{it.vhost}.distinct().size>1
    val sources=t.queues.filter{it.dlx!=null}.sortedWith(compareBy({it.vhost},{it.name}))
    val b=Builder()
    val loaded=linkedMapOf<Pair<String,String>,LoadedQueue>()
    fun touched(q:TopoQueue):List<String>{
        val names=mutableListOf(q.name)
        fun walk(cur:TopoQueue,path:Set<String>,depth:Int){
            if(cur.dlx==null||depth>=MAX_DLX_DEPTH)return
            names.add(exchangeLabel(cur.dlx))
            for(d in route(ix,cur.vhost,cur.dlx,cur.dlxRoutingKey).deliveries){
                names.add(d.name)
                val dq=d.queue?:continue
                if(dq.messages>0)loaded[dq.vhost to dq.name]=LoadedQueue(dq.vhost,dq.name,dq.messages)
                if(d.name !in path)walk(dq,path+d.name,depth+1)
            }
        }
        walk(q,setOf(q.name),0)
        return names
    }
    fun hop(cur:TopoQueue,path:List<String>,prefix:List<Any>,depth:Int):TopoItem? {
        val dlx=cur.dlx?:return null
        if(!b.room())return null
        val k=key(*(prefix+"dlx").toTypedArray())
        val r=route(ix,cur.vhost,dlx,cur.dlxRoutingKey)
        val children=mutableListOf<TopoItem>()
        if(r.missingExchange){
            if(b.room())children.add(b.item(k+"!missing","Exchange \"$dlx\" does not exist","dead letters are dropped","warning"))
        }else if(r.deliveries.isEmpty()){
            if(b.room())children.add(if(r.unknownKey&&dlx.isEmpty())b.item(k+"!key","Uses each message's original routing key","target depends on the message","info") else b.item(k+"!none","No queue is bound for this routing key","dead letters are dropped","warning"))
        }
        for((i,d)in r.deliveries.withIndex()){
            if(!b.room())break
            val dp=prefix+listOf("q",d.name,i)
            val dk=key(*dp.toTypedArray())
            val q=d.queue
            if(q==null){
                children.add(b.item(dk,d.name,"queue not found · dead letters are dropped","warning"));continue
            }
            val maybe=if(d.possible)" · if the key matches" else ""
            val target=Target("queue",q.vhost,q.name)
            if(q.name in path){
                children.add(b.item(dk,q.name,"cycle: back to an earlier queue · ${plural(q.messages,"msg")}$maybe","refresh",target=target));continue
            }
            val warn=q.messages>0
            val next=if(depth+1<MAX_DLX_DEPTH)hop(q,path+q.name,dp,depth+1)else null
            val desc=(if(warn)"⚠ " else "")+"DLQ · "+plural(q.messages,"msg")+(if(warn)" waiting" else "")+maybe+(if(q.dlx!=null&&depth+1>=MAX_DLX_DEPTH)" · chain continues" else "")
            children.add(b.item(dk,q.name,desc,if(warn)"warning" else "database",listOfNotNull(next),target))
        }
        val rkText=when(cur.dlxRoutingKey){null->"original routing key";""->"empty routing key";else->"key ${cur.dlxRoutingKey}"}
        return b.item(k,"→ "+exchangeLabel(dlx),rkText,"branch",children,Target("exchange",cur.vhost,dlx))
    }
    val items=mutableListOf<TopoItem>()
    for(q in sources){
        val names=touched(q)
        if(term.isNotEmpty()&&names.none{it.lowercase().contains(term)})continue
        if(!b.room())continue
        val prefix=listOf("c",q.vhost,q.name)
        val next=hop(q,listOf(q.name),prefix,0)
        items.add(b.item(key(*prefix.toTypedArray()),q.name,listOf(if(multi)q.vhost else "",stats(q)).filter{it.isNotEmpty()}.joinToString(" · "),"database",listOfNotNull(next),Target("queue",q.vhost,q.name)))
    }
    return DeadLetterTree(items,b.targets,b.parents,b.count,b.truncated,sources.size,loaded.values.sortedWith(compareByDescending<LoadedQueue>{it.messages}.thenBy{it.name}))
}
