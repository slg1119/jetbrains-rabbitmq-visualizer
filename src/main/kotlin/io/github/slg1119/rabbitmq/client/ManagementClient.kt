package io.github.slg1119.rabbitmq.client

import io.github.slg1119.rabbitmq.core.*
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.*
import java.net.URI
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.Base64

class ManagementClient(private val transport: HttpTransport) {
    suspend fun api(config: Config, password: String, method: String, path: String, body: JsonElement? = null): JsonElement? {
        val base = config.url.trim().trimEnd('/')
        val uri = runCatching { URI.create(base) }.getOrNull()
        if (uri == null || uri.scheme?.lowercase() !in setOf("http", "https") || uri.host == null || uri.userInfo != null)
            throw ApiError("Invalid URL (needs http:// or https://)", null)
        if (!path.startsWith("/api/")) throw ApiError("Bad API path $path", null)
        val headers = mutableMapOf(
            "authorization" to "Basic " + Base64.getEncoder().encodeToString("${config.username}:$password".toByteArray(StandardCharsets.UTF_8)),
            "accept" to "application/json, */*;q=0.5"
        )
        if (body != null) headers["content-type"] = "application/json"
        val res = try {
            transport.send(HttpRequestSpec(method, base + path, headers, body?.toString(), 4000))
        } catch (e: CancellationException) { throw e }
        catch (e: Exception) {
            val reason = if (e is java.net.http.HttpTimeoutException) "timed out after 4s" else "connection failed"
            throw ApiError("Cannot reach ${uri.host}: $reason", null)
        }
        val route = "$method ${path.substringBefore('?')}"
        if (res.status == 401) throw ApiError("Authentication failed (401) for user \"${config.username}\"", 401)
        if (res.status !in 200..299) {
            val detail = runCatching {
                val obj = RmqJson.parseToJsonElement(res.body).jsonObject
                (obj["reason"] ?: obj["error"])?.jsonPrimitive?.content ?: res.body
            }.getOrDefault(res.body)
            val statusText = when(res.status) { 400 -> "Bad Request"; 403 -> "Forbidden"; 404 -> "Not Found"; 500 -> "Internal Server Error"; else -> "" }
            throw ApiError("$route → ${res.status} $statusText${if (detail.isNotEmpty()) ": " + detail.take(300) else ""}", res.status)
        }
        if (res.body.isEmpty()) return null
        return try {
            val result=RmqJson.parseToJsonElement(res.body)
            fun valid(value:JsonElement):Boolean=when(value){
                is JsonObject->value.values.all(::valid)
                is JsonArray->value.all(::valid)
                is JsonPrimitive->value.isString||value==JsonNull||value.booleanOrNull!=null||value.content.matches(Regex("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?"))
            }
            require(valid(result))
            result
        }
        catch (e: Exception) { throw ApiError("$route did not return JSON", res.status) }
    }
    private fun n(name: String) = URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20").replace("%21", "!").replace("%27", "'").replace("%28", "(").replace("%29", ")").replace("%7E", "~")
    private fun v(vhost: String) = n(vhost.ifEmpty { "/" })
    private fun scoped(base: String, vhost: String?) = if (vhost.isNullOrEmpty()) base else "$base/${v(vhost)}"
    suspend fun listClusterNodes(c: Config, p: String) = list(c, p, "/api/nodes")
    suspend fun listClusterQueues(c: Config, p: String) = list(c, p, "/api/queues?columns=name,vhost,type,node,leader,members,online")
    private suspend fun list(c: Config, p: String, path: String): JsonArray = api(c, p, "GET", path) as? JsonArray ?: JsonArray(emptyList())
    suspend fun getDefinitions(c: Config, p: String) = api(c, p, "GET", "/api/definitions")
    suspend fun listConnections(c: Config, p: String) = list(c, p, "/api/connections?columns=name,user,vhost,peer_host,peer_port,client_properties.connection_name,client_properties.product,state,channels,protocol,recv_oct_details.rate,send_oct_details.rate,connected_at")
    suspend fun listChannels(c: Config, p: String) = list(c, p, "/api/channels?columns=name,user,vhost,connection_details.name,state,consumer_count,prefetch_count,messages_unacknowledged,message_stats.publish_details.rate,message_stats.deliver_get_details.rate,message_stats.ack_details.rate")
    suspend fun listExchanges(c: Config, p: String) = list(c, p, "/api/exchanges?columns=name,vhost,type,durable,auto_delete,internal,arguments,message_stats.publish_in_details.rate,message_stats.publish_out_details.rate")
    suspend fun listVhosts(c: Config, p: String) = list(c, p, "/api/vhosts?columns=name,messages,messages_ready,messages_unacknowledged")
    suspend fun getQueue(c: Config, p: String, vhost: String, queue: String) = api(c, p, "GET", "/api/queues/${v(vhost)}/${n(queue)}")
    suspend fun listQueueBindings(c: Config, p: String, vhost: String, queue: String) = list(c, p, "/api/queues/${v(vhost)}/${n(queue)}/bindings")
    suspend fun getVhost(c: Config, p: String, vhost: String) = api(c, p, "GET", "/api/vhosts/${v(vhost)}")
    /** Sets a vhost's tracing flag, sending its description, tags and default queue type back unchanged. */
    suspend fun setVhostTracing(c: Config, p: String, vhost: String, tracing: Boolean) {
        val info = getVhost(c, p, vhost) as? JsonObject ?: JsonObject(emptyMap())
        val meta = info["metadata"] as? JsonObject ?: JsonObject(emptyMap())
        val body = mutableMapOf<String, JsonElement>("tracing" to JsonPrimitive(tracing))
        val description = (info["description"] ?: meta["description"]) as? JsonPrimitive
        if (description != null && description.isString) body["description"] = description
        when (val tags = info["tags"] ?: meta["tags"]) {
            is JsonArray -> body["tags"] = JsonPrimitive(tags.mapNotNull { (it as? JsonPrimitive)?.content }.joinToString(","))
            is JsonPrimitive -> if (tags.isString) body["tags"] = tags
            else -> {}
        }
        val dqt = info["default_queue_type"] as? JsonPrimitive
        if (dqt != null && dqt.isString) body["default_queue_type"] = dqt
        api(c, p, "PUT", "/api/vhosts/${v(vhost)}", JsonObject(body))
    }
    suspend fun getExchange(c: Config, p: String, vhost: String, exchange: String) = api(c, p, "GET", "/api/exchanges/${v(vhost)}/${n(exchange.ifEmpty { "amq.default" })}")
    suspend fun listExchangeBindings(c: Config, p: String, vhost: String, exchange: String) = list(c, p, "/api/exchanges/${v(vhost)}/${n(exchange.ifEmpty { "amq.default" })}/bindings/source")
    suspend fun listVhostQueues(c: Config, p: String, vhost: String) = list(c, p, "/api/queues/${v(vhost)}?columns=name,vhost,arguments,messages_ready")
    suspend fun listBindings(c: Config, p: String, vhost: String? = null) = list(c, p, "${scoped("/api/bindings", vhost)}?columns=source,vhost,destination,destination_type,routing_key")
    suspend fun listTopologyExchanges(c: Config, p: String, vhost: String? = null) = list(c, p, "${scoped("/api/exchanges", vhost)}?columns=name,vhost,type,internal")
    suspend fun listTopologyQueues(c: Config, p: String, vhost: String? = null) = list(c, p, "${scoped("/api/queues", vhost)}?columns=name,vhost,arguments,messages,consumers")
    suspend fun listAdminVhosts(c: Config, p: String) = list(c, p, "/api/vhosts?columns=name,messages,messages_ready,messages_unacknowledged,tracing,default_queue_type,metadata")
    suspend fun listUsers(c: Config, p: String) = list(c, p, "/api/users?columns=name,tags")
    suspend fun listPermissions(c: Config, p: String) = list(c, p, "/api/permissions")
    suspend fun listPolicies(c: Config, p: String) = list(c, p, "/api/policies")
    suspend fun putPolicy(c: Config, p: String, vhost: String, name: String, pattern: String,
                          applyTo: String, priority: JsonPrimitive, definition: JsonObject) {
        api(c, p, "PUT", "/api/policies/${v(vhost)}/${n(name)}", buildJsonObject {
            put("pattern", pattern)
            put("apply-to", applyTo)
            put("priority", priority)
            put("definition", definition)
        })
    }
    suspend fun deletePolicy(c: Config, p: String, vhost: String, name: String) {
        api(c, p, "DELETE", "/api/policies/${v(vhost)}/${n(name)}")
    }
    suspend fun listShovelStatus(c: Config, p: String, vhost: String?) = list(c, p, scoped("/api/shovels", vhost))
    suspend fun listFederationLinks(c: Config, p: String, vhost: String?) = list(c, p, scoped("/api/federation-links", vhost))
    suspend fun listFeatureFlags(c: Config, p: String) = list(c, p, "/api/feature-flags?columns=name,state,stability,desc")
    suspend fun getOverviewInfo(c: Config, p: String) = api(c, p, "GET", "/api/overview?columns=cluster_name,node,rabbitmq_version,erlang_version,management_version")
    suspend fun listNodeInfo(c: Config, p: String) = list(c, p, "/api/nodes?columns=name,type,running,uptime,rabbitmq_version,erlang_version,enabled_plugins,applications")
    suspend fun getRatesMode(c: Config, p: String) = api(c, p, "GET", "/api/overview?columns=rates_mode,rabbitmq_version")
    suspend fun listFlowQueues(c: Config, p: String, vhost: String? = null) = list(c, p, "${scoped("/api/queues", vhost)}?columns=name,vhost,messages,messages_ready,messages_unacknowledged,consumers,arguments,message_stats.publish_details.rate,message_stats.deliver_get_details.rate")
    suspend fun listFlowExchanges(c: Config, p: String, vhost: String? = null) = list(c, p, "${scoped("/api/exchanges", vhost)}?columns=name,vhost,type,internal,message_stats.publish_in_details.rate,message_stats.publish_out_details.rate")
    suspend fun listFlowChannels(c: Config, p: String, vhost: String? = null) = list(c, p, "${if (vhost.isNullOrEmpty()) "/api/channels" else "/api/vhosts/${v(vhost)}/channels"}?columns=name,vhost,connection_details.name,message_stats.publish_details.rate")
    suspend fun listFlowConnections(c: Config, p: String, vhost: String? = null) = list(c, p, "${if (vhost.isNullOrEmpty()) "/api/connections" else "/api/vhosts/${v(vhost)}/connections"}?columns=name,user,peer_host,client_properties.connection_name,client_properties.product")
    suspend fun listFlowConsumers(c: Config, p: String, vhost: String? = null) = list(c, p, "${scoped("/api/consumers", vhost)}?columns=queue.name,queue.vhost,channel_details.name,channel_details.connection_name")

    suspend fun fetchRaw(config: Config, password: String): io.github.slg1119.rabbitmq.domain.RawData = kotlinx.coroutines.coroutineScope {
        val overview = api(config, password, "GET", "/api/overview?columns=cluster_name,rabbitmq_version,object_totals") as? JsonObject ?: JsonObject(emptyMap())
        val queuesPath = if (config.vhost.isEmpty()) "/api/queues" else "/api/queues/${v(config.vhost)}"
        val queues = list(config, password, "$queuesPath?columns=name,vhost,type,durable,auto_delete,messages,messages_ready,messages_unacknowledged,consumers,state,arguments,message_stats")
        val nodes = list(config, password, "/api/nodes?columns=name,running,mem_used,mem_limit,mem_alarm,disk_free,disk_free_limit,disk_free_alarm,uptime")
        io.github.slg1119.rabbitmq.domain.RawData(
            RmqJson.decodeFromJsonElement(overview),
            RmqJson.decodeFromJsonElement(queues),
            RmqJson.decodeFromJsonElement(nodes))
    }

    suspend fun getMessages(c: Config, p: String, vhost: String, queue: String, count: Int, requeue: Boolean = true, opts: GetMessagesOptions = GetMessagesOptions()): JsonArray =
        api(c,p,"POST","/api/queues/${v(vhost)}/${n(queue)}/get",buildJsonObject {
            put("count",count.coerceIn(1,opts.max.coerceAtLeast(1)))
            put("ackmode",if(requeue)"ack_requeue_true" else "ack_requeue_false")
            put("encoding","auto")
            opts.truncate?.let{put("truncate",it)}
        }) as? JsonArray ?: JsonArray(emptyList())
    suspend fun publish(c:Config,p:String,input:PublishInput): PublishResult {
        if(input.routingKey.isEmpty() && input.exchange.isNullOrEmpty()) throw ApiError("Give a queue or an exchange",null)
        val properties=buildJsonObject {
            input.properties?.forEach{(k,v)->put(k,v)}
            put("delivery_mode",if(input.persistent==false)1 else 2)
            if(!input.contentType.isNullOrEmpty())put("content_type",input.contentType)
            if(!input.headers.isNullOrEmpty())put("headers",input.headers)
        }
        return publishRaw(c,p,input.vhost,input.exchange.orEmpty(),input.routingKey,properties,input.payload,input.payloadEncoding?:"string")
    }
    suspend fun publishRaw(c:Config,p:String,vhost:String,exchange:String,routingKey:String,properties:JsonObject,payload:String,payloadEncoding:String):PublishResult {
        val result=api(c,p,"POST","/api/exchanges/${v(vhost)}/${n(exchange.ifEmpty{"amq.default"})}/publish",buildJsonObject {
            put("properties",properties);put("routing_key",routingKey);put("payload",payload);put("payload_encoding",payloadEncoding)
        }) as? JsonObject
        return PublishResult(result?.get("routed")==JsonPrimitive(true))
    }
    suspend fun publishToQueue(c:Config,p:String,input:PublishToQueueInput):PublishResult=publish(c,p,PublishInput(input.vhost,"",input.queue,input.payload,input.payloadEncoding,input.contentType,input.headers,input.persistent,input.properties))
    suspend fun purgeQueue(c:Config,p:String,vhost:String,queue:String){api(c,p,"DELETE","/api/queues/${v(vhost)}/${n(queue)}/contents")}
    suspend fun deleteQueue(c:Config,p:String,vhost:String,queue:String,opts:DeleteQueueOptions=DeleteQueueOptions()){
        val query=buildList {if(opts.ifEmpty)add("if-empty=true");if(opts.ifUnused)add("if-unused=true")}.joinToString("&")
        api(c,p,"DELETE","/api/queues/${v(vhost)}/${n(queue)}"+if(query.isEmpty())"" else "?$query")
    }
    suspend fun declareQueue(c:Config,p:String,vhost:String,queue:String,body:DeclareQueueInput=DeclareQueueInput()){
        api(c,p,"PUT","/api/queues/${v(vhost)}/${n(queue)}",buildJsonObject{put("durable",body.durable);put("auto_delete",body.auto_delete);put("arguments",body.arguments)})
    }
    suspend fun declareExchange(c:Config,p:String,vhost:String,name:String,type:String,durable:Boolean=true,autoDelete:Boolean=false,internal:Boolean=false){
        api(c,p,"PUT","/api/exchanges/${v(vhost)}/${n(name)}",buildJsonObject{
            put("type",type);put("durable",durable);put("auto_delete",autoDelete);put("internal",internal);put("arguments",JsonObject(emptyMap()))
        })
    }
    suspend fun deleteExchange(c:Config,p:String,vhost:String,name:String,ifUnused:Boolean=false){
        api(c,p,"DELETE","/api/exchanges/${v(vhost)}/${n(name)}"+if(ifUnused)"?if-unused=true" else "")
    }
    suspend fun closeConnection(c:Config,p:String,name:String){api(c,p,"DELETE","/api/connections/${n(name)}")}
    suspend fun shovelsEnabled(c:Config,p:String):Boolean=try {api(c,p,"GET","/api/shovels");true}catch(e:ApiError){if(e.status in listOf(400,404))false else throw e}
    suspend fun putShovel(c:Config,p:String,vhost:String,name:String,value:ShovelValue){api(c,p,"PUT","/api/parameters/shovel/${v(vhost)}/${n(name)}",buildJsonObject{put("value",value)})}
    suspend fun deleteShovel(c:Config,p:String,vhost:String,name:String){try{api(c,p,"DELETE","/api/parameters/shovel/${v(vhost)}/${n(name)}")}catch(e:ApiError){if(e.status!=404)throw e}}
    suspend fun listShovels(c:Config,p:String,vhost:String)=list(c,p,"/api/shovels/${v(vhost)}")
    suspend fun bindQueue(c:Config,p:String,vhost:String,exchange:String,queue:String,routingKey:String,args:JsonObject=JsonObject(emptyMap())){
        bind(c,p,vhost,exchange,queue,BindingDestination.QUEUE,routingKey,args)
    }
    private fun bindingPath(vhost:String,source:String,destination:String,type:BindingDestination) =
        "/api/bindings/${v(vhost)}/e/${n(source)}/${type.segment}/${n(destination)}"
    suspend fun bind(c:Config,p:String,vhost:String,source:String,destination:String,type:BindingDestination,routingKey:String,args:JsonObject=JsonObject(emptyMap())){
        api(c,p,"POST",bindingPath(vhost,source,destination,type),buildJsonObject{put("routing_key",routingKey);put("arguments",args)})
    }
    suspend fun unbind(c:Config,p:String,vhost:String,source:String,destination:String,type:BindingDestination,propertiesKey:String){
        api(c,p,"DELETE","${bindingPath(vhost,source,destination,type)}/${n(propertiesKey)}")
    }
}
enum class BindingDestination(val segment:String) { QUEUE("q"), EXCHANGE("e") }
typealias ShovelValue = JsonObject
typealias RawData = io.github.slg1119.rabbitmq.domain.RawData
data class GetMessagesOptions(val max:Int=100,val truncate:Int?=50000)
data class DeleteQueueOptions(val ifEmpty:Boolean=false,val ifUnused:Boolean=false)
data class DeclareQueueInput(val durable:Boolean=true,val auto_delete:Boolean=false,val arguments:JsonObject=JsonObject(emptyMap()))
data class PublishInput(val vhost:String,val exchange:String?=null,val routingKey:String,val payload:String,val payloadEncoding:String?=null,val contentType:String?=null,val headers:JsonObject?=null,val persistent:Boolean?=null,val properties:JsonObject?=null)
data class PublishToQueueInput(val vhost:String,val queue:String,val payload:String,val payloadEncoding:String?=null,val contentType:String?=null,val headers:JsonObject?=null,val persistent:Boolean?=null,val properties:JsonObject?=null)
data class PublishResult(val routed:Boolean)
typealias PeekedMessage = JsonObject
