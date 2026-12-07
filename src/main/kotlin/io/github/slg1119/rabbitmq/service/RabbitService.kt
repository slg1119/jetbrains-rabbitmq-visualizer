package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.*
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

class RabbitService(val host: Host, transport: HttpTransport, val scope: CoroutineScope) {
    val registry = RequestRegistry()
    val client = ManagementClient(transport)
    var connections: ConnectionSource = SettingsConnectionSource(host)
    var streamBrowser = StreamBrowser()
    var taps: TapEngine = NoopTapEngine
    private val poller = Poller(this)
    val snapshot: Snapshot get() = poller.snapshot
    private var registered = false
    suspend fun connection(): Connection = connections.connection()
    suspend fun <T> mutate(action: String, block: suspend (Connection) -> T): T {
        val connection = connection()
        if (connection.readOnly) throw failure("not_permitted", "$action is disabled: the RabbitMQ Visualizer readOnly setting is on.")
        try { return block(connection) } catch(e: CancellationException) {throw e} catch(e: Exception){throw mapError(action,e)} finally {pollSoon()}
    }
    suspend fun poll(): Snapshot = poller.poll()
    fun pollSoon() = poller.pollSoon()
    fun start() {
        if(!registered){ALL_HANDLER_GROUPS.forEach{it.register(this)};registered=true}
        poller.start(); io.github.slg1119.rabbitmq.mcp.startMcp(this)
    }
    fun stop() { io.github.slg1119.rabbitmq.mcp.stopMcp(this); poller.stop() }
}
