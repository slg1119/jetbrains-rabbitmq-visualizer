package io.github.slg1119.rabbitmq.dev

import com.sun.net.httpserver.HttpServer
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.bridge.BridgeRouter
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.net.InetSocketAddress
import java.nio.file.Path
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors

class FixtureTransport : HttpTransport {
    private val routes = RmqJson.parseToJsonElement(requireNotNull(javaClass.getResourceAsStream("/devfixtures/core.json")).bufferedReader().use{it.readText()}).jsonObject
    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
        val uri=java.net.URI.create(request.url)
        val key="${request.method} ${uri.rawPath}${uri.rawQuery?.let{"?$it"}?:""}"
        val result=(routes[key]?:routes.entries.firstOrNull{it.key.endsWith("*")&&key.startsWith(it.key.dropLast(1))}?.value)?.jsonObject
        return if(result==null)HttpResponseSpec(404,"{}") else HttpResponseSpec(result.getValue("status").jsonPrimitive.int,result.getValue("body").toString())
    }
}
class DevHost : Host {
    val listeners=CopyOnWriteArrayList<(String,JsonElement)->Unit>()
    private val values=java.util.concurrent.ConcurrentHashMap<String,JsonElement>()
    private val settingsMap=java.util.concurrent.ConcurrentHashMap(RmqJson.encodeToJsonElement(Config.serializer(),DEFAULT_CONFIG).jsonObject)
    override val storage=object:KeyValueStore{
        override suspend fun get(key:String)=values[key]
        override suspend fun set(key:String,value:JsonElement){values[key]=value}
        override suspend fun delete(key:String){values.remove(key)}
        override suspend fun keys()=values.keys.toList()
        override fun onDidChange(listener:(String)->Unit)=AutoCloseable{}
    }
    override val settings=object:SettingsStore{
        private val subscribers=CopyOnWriteArrayList<(String)->Unit>()
        override fun all()=JsonObject(settingsMap.toMap())
        override fun get(key:String)=settingsMap[key]
        override fun set(key:String,value:JsonElement){settingsMap[key]=value;subscribers.forEach{it(key)}}
        override fun onDidChange(listener:(String)->Unit):AutoCloseable{subscribers.add(listener);return AutoCloseable{subscribers.remove(listener)}}
    }
    override val secrets=object:SecretStore{
        override suspend fun get(key:String):String?=null
        override suspend fun set(key:String,value:String){}
        override suspend fun delete(key:String){}
    }
    override fun emit(event:String,payload:JsonElement){listeners.forEach{it("plugin",buildJsonObject{put("event",event);put("payload",payload)})}}
    override fun statusBar(state:StatusBarState){}
    override fun notify(title:String,body:String){}
    override fun log(message:String){}
    override fun workspaceRoot():Path?=null
    override fun onWorkspaceChanged(listener:()->Unit)=AutoCloseable{}
    override suspend fun saveFile(suggestedName:String,mimeType:String,data:ByteArray)="cancelled"
    override fun openExternal(url:String)=false
}
fun main(args:Array<String>){
    require("--fixtures" in args) { "DevServer only supports fictional fixtures" }
    val port=args.indexOf("--port").takeIf{it>=0}?.let{args[it+1].toInt()}?:47700
    val host=DevHost()
    val service=RabbitService(host,FixtureTransport(),CoroutineScope(SupervisorJob()+Dispatchers.Default))
    service.start()
    val router=BridgeRouter(service)
    val server=HttpServer.create(InetSocketAddress("127.0.0.1",port),0)
    server.executor=Executors.newCachedThreadPool()
    val root=Path.of("ui/dist").toAbsolutePath().normalize()
    server.createContext("/"){ exchange ->
        val expected="127.0.0.1:$port"
        if(exchange.requestHeaders.getFirst("Host")!=expected){exchange.sendResponseHeaders(403,-1);exchange.close();return@createContext}
        when(exchange.requestURI.path){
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
