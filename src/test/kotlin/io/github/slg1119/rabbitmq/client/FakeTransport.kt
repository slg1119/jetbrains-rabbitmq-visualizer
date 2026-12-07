package io.github.slg1119.rabbitmq.client

import java.net.URI

class FakeTransport(routes:Map<String,HttpResponseSpec>):HttpTransport{
    val routes=routes.toMutableMap()
    val requests=mutableListOf<HttpRequestSpec>()
    var failure:Exception?=null
    override suspend fun send(request:HttpRequestSpec):HttpResponseSpec{
        requests.add(request)
        failure?.let{throw it}
        val uri=URI.create(request.url)
        val key="${request.method} ${uri.rawPath}${uri.rawQuery?.let{"?$it"}?:""}"
        return routes[key]?:routes.entries.firstOrNull{it.key.endsWith("*")&&key.startsWith(it.key.dropLast(1))}?.value?:HttpResponseSpec(404,"{}")
    }
}
