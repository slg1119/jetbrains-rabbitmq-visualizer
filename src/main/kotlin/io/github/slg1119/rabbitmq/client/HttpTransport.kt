package io.github.slg1119.rabbitmq.client

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

data class HttpRequestSpec(val method: String, val url: String, val headers: Map<String, String>, val body: String?, val timeoutMs: Long)
data class HttpResponseSpec(val status: Int, val body: String)
fun interface HttpTransport { suspend fun send(request: HttpRequestSpec): HttpResponseSpec }
class JdkHttpTransport : HttpTransport {
    private val client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()
    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec = withContext(Dispatchers.IO) {
        val builder = HttpRequest.newBuilder(URI.create(request.url)).timeout(Duration.ofMillis(request.timeoutMs))
        request.headers.forEach { (name, value) -> builder.header(name, value) }
        builder.method(request.method, request.body?.let(HttpRequest.BodyPublishers::ofString) ?: HttpRequest.BodyPublishers.noBody())
        val response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString())
        HttpResponseSpec(response.statusCode(), response.body())
    }
}
