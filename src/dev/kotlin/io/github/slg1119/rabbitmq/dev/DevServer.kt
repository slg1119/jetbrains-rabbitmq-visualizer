package io.github.slg1119.rabbitmq.dev

import com.sun.net.httpserver.HttpServer
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.bridge.BridgeRouter
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.file.Path
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors

class FixtureTransport : HttpTransport {
    private val routes = buildMap<String,JsonElement> {
        val resources=javaClass.classLoader.getResources("devfixtures")
        while(resources.hasMoreElements()){
            val url=resources.nextElement()
            if(url.protocol=="file"){
                Files.list(Path.of(url.toURI())).use{files->files.filter{it.toString().endsWith(".json")}.sorted().forEach{file->putAll(RmqJson.parseToJsonElement(Files.readString(file)).jsonObject)}}
            }
        }
    }
    private fun rows(route: String) = routes.getValue("GET $route").jsonObject.getValue("body").jsonArray

    // Each fixture session starts with the console sample and two editable queue policies.
    private val policies = (rows("/api/policies") +
        RmqJson.parseToJsonElement("""[
          {"vhost":"/","name":"orders-ttl","pattern":"^orders\\.","apply-to":"queues","priority":5,
           "definition":{"message-ttl":60000,"dead-letter-exchange":"orders.dlx"}},
          {"vhost":"/","name":"analytics-cap","pattern":"^analytics\\.","apply-to":"queues","priority":2,
           "definition":{"max-length":100000,"overflow":"reject-publish"}}
        ]""").jsonArray).associateByTo(linkedMapOf()) {
        it.jsonObject.getValue("vhost").jsonPrimitive.content to it.jsonObject.getValue("name").jsonPrimitive.content
    }

    private fun policyRequest(request: HttpRequestSpec, path: String): HttpResponseSpec = synchronized(policies) {
        if (request.method == "GET" && path == "/api/policies")
            return HttpResponseSpec(200, JsonArray(policies.values.toList()).toString())
        val parts = path.split('/')
        if (parts.size != 5) return HttpResponseSpec(404, "{}")
        val vhost = URLDecoder.decode(parts[3], Charsets.UTF_8)
        val name = URLDecoder.decode(parts[4], Charsets.UTF_8)
        when (request.method) {
            "PUT" -> {
                val body = RmqJson.parseToJsonElement(requireNotNull(request.body)).jsonObject
                val policy = JsonObject(body + mapOf("vhost" to JsonPrimitive(vhost), "name" to JsonPrimitive(name)))
                val previous = policies.put(vhost to name, policy)
                HttpResponseSpec(if (previous == null) 201 else 204, "")
            }
            "DELETE" -> if (policies.remove(vhost to name) != null) HttpResponseSpec(204, "") else HttpResponseSpec(404, "{}")
            else -> HttpResponseSpec(404, "{}")
        }
    }

    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
        val uri=java.net.URI.create(request.url)
        if (uri.rawPath == "/api/policies" || uri.rawPath.startsWith("/api/policies/"))
            return policyRequest(request, uri.rawPath)
        val base = uri.rawPath.substringBeforeLast('/')
        if (request.method == "GET" && (base == "/api/shovels" || base == "/api/federation-links")) {
            val vhost = URLDecoder.decode(uri.rawPath.substringAfterLast('/'), Charsets.UTF_8)
            val scoped = rows(base).filter { it.jsonObject["vhost"] == JsonPrimitive(vhost) }
            return HttpResponseSpec(200, JsonArray(scoped).toString())
        }
        val key="${request.method} ${uri.rawPath}${uri.rawQuery?.let{"?$it"}?:""}"
        // The single-node fixture's queue snapshot omits placement. Cluster needs it to count queues.
        if (key == "GET /api/queues?columns=name,vhost,type,node,leader,members,online") {
            val node = rows("/api/nodes").single().jsonObject.getValue("name")
            val queues = rows("/api/queues*").map { JsonObject(it.jsonObject + ("node" to node)) }
            return HttpResponseSpec(200, JsonArray(queues).toString())
        }
        val result=(routes[key]?:routes.entries.firstOrNull{it.key.endsWith("*")&&key.startsWith(it.key.dropLast(1))}?.value)?.jsonObject
        return if(result==null)HttpResponseSpec(404,"{}") else HttpResponseSpec(result.getValue("status").jsonPrimitive.int,result.getValue("body").toString())
    }
}
class DevHost(private val directory:Path=Path.of("build/devserver"), initialWorkspace:Path?=null) : Host {
    val listeners=CopyOnWriteArrayList<(String,JsonElement)->Unit>()
    private fun read(name:String):JsonObject {
        val path=directory.resolve(name+".json")
        return if(Files.exists(path)) RmqJson.parseToJsonElement(Files.readString(path)).jsonObject else JsonObject(emptyMap())
    }
    private fun write(name:String,values:Map<String,JsonElement>){
        Files.createDirectories(directory)
        val path=directory.resolve(name+".json")
        val temp=Files.createTempFile(directory,name,".tmp",java.nio.file.attribute.PosixFilePermissions.asFileAttribute(java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")))
        try {
            Files.writeString(temp,JsonObject(values).toString())
            Files.move(temp,path,java.nio.file.StandardCopyOption.REPLACE_EXISTING,java.nio.file.StandardCopyOption.ATOMIC_MOVE)
        }finally{Files.deleteIfExists(temp)}
    }
    private fun events(channel:String,key:String){listeners.forEach{it(channel,buildJsonObject{put("key",key)})}}
    private val values=java.util.concurrent.ConcurrentHashMap(read("storage"))
    private val settingsMap=java.util.concurrent.ConcurrentHashMap(RmqJson.encodeToJsonElement(Config.serializer(),DEFAULT_CONFIG).jsonObject + mapOf("flowSeconds" to JsonPrimitive(2),"readOnly" to JsonPrimitive(false),"autoDetectEnv" to JsonPrimitive(true),"mcpAllowWrites" to JsonPrimitive(false)) + read("settings"))
    private val secretMap=java.util.concurrent.ConcurrentHashMap(read("secrets"))
    override val storage=object:KeyValueStore{
        private val subscribers=CopyOnWriteArrayList<(String)->Unit>()
        override suspend fun get(key:String)=values[key]
        override suspend fun set(key:String,value:JsonElement){synchronized(values){values[key]=value;write("storage",values)};subscribers.forEach{it(key)};events("storage",key)}
        override suspend fun delete(key:String){synchronized(values){values.remove(key);write("storage",values)};subscribers.forEach{it(key)};events("storage",key)}
        override suspend fun keys()=values.keys.toList()
        override fun onDidChange(listener:(String)->Unit):AutoCloseable{subscribers.add(listener);return AutoCloseable{subscribers.remove(listener)}}
    }
    override val settings=object:SettingsStore{
        private val subscribers=CopyOnWriteArrayList<(String)->Unit>()
        override fun all()=JsonObject(settingsMap.toMap())
        override fun get(key:String)=settingsMap[key]
        override fun set(key:String,value:JsonElement){synchronized(settingsMap){settingsMap[key]=value;write("settings",settingsMap)};subscribers.forEach{it(key)};events("settings",key)}
        override fun onDidChange(listener:(String)->Unit):AutoCloseable{subscribers.add(listener);return AutoCloseable{subscribers.remove(listener)}}
    }
    override val secrets=object:SecretStore{
        override suspend fun get(key:String):String?=secretMap[key]?.jsonPrimitive?.contentOrNull
        override suspend fun set(key:String,value:String){synchronized(secretMap){secretMap[key]=JsonPrimitive(value);write("secrets",secretMap)}}
        override suspend fun delete(key:String){synchronized(secretMap){secretMap.remove(key);write("secrets",secretMap)}}
    }
    override fun emit(event:String,payload:JsonElement){listeners.forEach{it("plugin",buildJsonObject{put("event",event);put("payload",payload)})}}
    override fun statusBar(state:StatusBarState){}
    override fun notify(title:String,body:String){}
    override fun log(message:String){}
    private val workspaceListeners=CopyOnWriteArrayList<()->Unit>()
    @Volatile var workspace:Path?=initialWorkspace
        set(value){if(field!=value){field=value;workspaceListeners.forEach{it()}}}
    override fun workspaceRoot()=workspace
    override fun onWorkspaceChanged(listener:()->Unit):AutoCloseable{
        workspaceListeners.add(listener)
        return AutoCloseable{workspaceListeners.remove(listener)}
    }
    override suspend fun saveFile(suggestedName:String,mimeType:String,data:ByteArray)="cancelled"
    override fun openExternal(url:String)=false
}
fun main(args:Array<String>){
    val port=args.indexOf("--port").takeIf{it>=0}?.let{args[it+1].toInt()}?:47700
    val workspace=args.indexOf("--workspace").takeIf{it>=0}?.let{Path.of(args[it+1]).toAbsolutePath().normalize()}
    val host=DevHost(initialWorkspace=workspace)
    val service=RabbitService(host,if("--fixtures" in args)FixtureTransport() else JdkHttpTransport(),CoroutineScope(SupervisorJob()+Dispatchers.Default))
    service.start()
    val ide = "--ide" in args
    val ideCalls = CopyOnWriteArrayList<JsonObject>()
    fun record(method: String, input: JsonObject) {
        ideCalls.add(buildJsonObject { put("method", method); put("input", input) })
    }
    val router=BridgeRouter(service,
        findUsages = if (ide) { name -> record("ide.findUsages", buildJsonObject { put("name", name) }) } else null,
        openMessage = if (ide) { request -> record("ide.openMessage", buildJsonObject {
            put("title", request.message.title); put("content", request.message.content); put("language", request.language)
        }) } else null,
        diffMessages = if (ide) { request -> record("ide.diffMessages", buildJsonObject {
            putJsonObject("left") { put("title", request.left.title); put("content", request.left.content) }
            putJsonObject("right") { put("title", request.right.title); put("content", request.right.content) }
            put("language", request.language)
        }) } else null,
    )
    val server=HttpServer.create(InetSocketAddress("127.0.0.1",port),0)
    server.executor=Executors.newCachedThreadPool()
    val root=Path.of("ui/dist").toAbsolutePath().normalize()
    server.createContext("/"){ exchange ->
        val expected="127.0.0.1:$port"
        if(exchange.requestHeaders.getFirst("Host")!=expected){exchange.sendResponseHeaders(403,-1);exchange.close();return@createContext}
        when(exchange.requestURI.path){
            "/ide-calls" -> {
                if (!ide) { exchange.sendResponseHeaders(404, -1); exchange.close(); return@createContext }
                when (exchange.requestMethod) {
                    "GET" -> {
                        val data = JsonArray(ideCalls.toList()).toString().toByteArray()
                        exchange.responseHeaders.set("Content-Type", "application/json")
                        exchange.sendResponseHeaders(200, data.size.toLong())
                        exchange.responseBody.use { it.write(data) }
                    }
                    "DELETE" -> { ideCalls.clear(); exchange.sendResponseHeaders(204, -1); exchange.close() }
                    else -> { exchange.sendResponseHeaders(405, -1); exchange.close() }
                }
            }
            "/rpc"->{
                if(exchange.requestMethod!="POST"||exchange.requestHeaders.getFirst("Origin")!="http://$expected"){exchange.sendResponseHeaders(403,-1);exchange.close();return@createContext}
                val message=RmqJson.parseToJsonElement(exchange.requestBody.bufferedReader().readText()).jsonObject
                val response=runBlocking{router.dispatch(message.getValue("method").jsonPrimitive.content,message["params"] as? JsonObject?:JsonObject(emptyMap()))}.toString().toByteArray()
                exchange.responseHeaders.set("Content-Type","application/json");exchange.sendResponseHeaders(200,response.size.toLong())
                exchange.responseBody.use{it.write(response)}
            }
            "/events"->{
                exchange.responseHeaders.set("Content-Type","text/event-stream");exchange.sendResponseHeaders(200,0)
                val stream=exchange.responseBody
                val events=java.util.concurrent.LinkedBlockingQueue<String>()
                val listener:(String,JsonElement)->Unit={channel,payload->events.offer(buildJsonObject{put("channel",channel);put("payload",payload)}.toString())}
                host.listeners.add(listener)
                try{while(true){val data=events.poll(10,java.util.concurrent.TimeUnit.SECONDS);stream.write((if(data==null)": ping\n\n" else "data: $data\n\n").toByteArray());stream.flush()}}catch(_:java.io.IOException){}finally{host.listeners.remove(listener);exchange.close()}
            }
            else->{
                val path=root.resolve(exchange.requestURI.path.removePrefix("/").ifEmpty{"index.html"}).normalize()
                if(!path.startsWith(root)||!Files.isRegularFile(path)){exchange.sendResponseHeaders(404,-1);exchange.close();return@createContext}
                val data=Files.readAllBytes(path)
                exchange.responseHeaders.set("Content-Type",when(path.toString().substringAfterLast('.')){"js"->"text/javascript";"css"->"text/css";"html"->"text/html";else->"application/octet-stream"})
                exchange.sendResponseHeaders(200,data.size.toLong());exchange.responseBody.use{it.write(data)}
            }
        }
    }
    server.start()
    println("DevServer http://127.0.0.1:$port/")
}
