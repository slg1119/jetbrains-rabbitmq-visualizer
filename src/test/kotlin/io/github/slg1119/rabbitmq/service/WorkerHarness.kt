package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.Snapshot
import kotlinx.coroutines.CoroutineScope
import kotlinx.serialization.json.*
import java.nio.file.Path
import java.util.Base64
import kotlin.coroutines.EmptyCoroutineContext

/** One recorded HTTP call: URL, decoded Basic credentials and method (the TS tests' `Seen`). */
data class Seen(val url: String, val auth: String, val method: String)

/** A broker stub: `answer` maps each request to a JSON body (TS `globalThis.fetch` stubs). */
class StubBroker(var answer: (HttpRequestSpec) -> HttpResponseSpec) : HttpTransport {
    val calls = mutableListOf<Seen>()
    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
        val header = request.headers["authorization"]?.takeIf { it.startsWith("Basic ") }?.removePrefix("Basic ")
        val auth = header?.let { String(Base64.getDecoder().decode(it)) }.orEmpty()
        calls.add(Seen(request.url, auth, request.method))
        return answer(request)
    }
    companion object {
        fun json(body: String, status: Int = 200) = HttpResponseSpec(status, body)
        /** The three polling endpoints; `queues()` is read on every poll. */
        fun polling(queues: () -> String) = StubBroker { r ->
            when {
                "/api/overview" in r.url -> json("{}")
                "/api/queues" in r.url -> json(queues())
                else -> json("[]")
            }
        }
    }
}

/** TestHost plus a focused project root and workspace-change events (TestHost ignores them). */
class WorkspaceHost(val inner: TestHost = TestHost()) : Host by inner {
    @Volatile var root: Path? = null
    private val listeners = mutableListOf<() -> Unit>()
    override fun workspaceRoot(): Path? = root
    override fun onWorkspaceChanged(listener: () -> Unit): AutoCloseable { listeners.add(listener); return AutoCloseable { listeners.remove(listener) } }
    /** Focuses another project (TS `worker.emit('workspace.changed', …)`). */
    fun focus(path: Path?) { root = path; listeners.toList().forEach { it() } }
}

/** TS `mountWorker`: a started RabbitService whose profile source stays on the test scheduler. */
class Worker(val host: WorkspaceHost, transport: HttpTransport, scope: CoroutineScope) {
    val service = RabbitService(host, transport, scope)
    val profiles = ProfileConnectionSource(host, scope, EmptyCoroutineContext).also { service.connections = it }
    init { service.start() }
    suspend fun request(name: String, input: JsonElement? = null): JsonElement = service.registry.dispatch(name, input)
    suspend fun snapshot(name: String = "rmq.refresh"): Snapshot = RmqJson.decodeFromJsonElement(Snapshot.serializer(), request(name))
    fun deactivate() = service.stop()
}

fun obj(json: String): JsonObject = Json.parseToJsonElement(json).jsonObject
suspend fun TestHost.storage(key: String): JsonElement? = storage.get(key)
