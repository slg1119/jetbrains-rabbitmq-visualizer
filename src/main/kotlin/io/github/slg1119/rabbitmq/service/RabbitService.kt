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
    var taps: TapEngine = NoopTapEngine
    @Volatile var snapshot: Snapshot = emptySnapshot(DEFAULT_CONFIG.url)
        private set
    private var loop: Job? = null
    private var flight: Deferred<Snapshot>? = null
    private var subscription: AutoCloseable? = null
    private var registered = false
    private var rerun = false
    private var lastStatus: StatusBarState? = null
    suspend fun connection(): Connection = connections.connection()
    suspend fun <T> mutate(action: String, block: suspend (Connection) -> T): T {
        val connection = connection()
        if (connection.readOnly) throw failure("not_permitted", "$action is disabled: the RabbitMQ Visualizer readOnly setting is on.")
        try { return block(connection) } catch(e: CancellationException) {throw e} catch(e: Exception){throw mapError(action,e)} finally {pollSoon()}
    }
    suspend fun poll(): Snapshot {
        val work = synchronized(this) {
            flight ?: scope.async(start = CoroutineStart.LAZY) {
                try {
                    val c = connection()
                    snapshot = summarize(client.fetchRaw(c.config,c.password), c.config, snapshot.history,System.currentTimeMillis())
                } catch(e: CancellationException){throw e} catch(e: Exception) {
                    snapshot = errorSnapshot(snapshot,snapshot.url,e.message ?: "RabbitMQ is unreachable",System.currentTimeMillis())
                }
                host.emit("rmq.updated",RmqJson.encodeToJsonElement(Snapshot.serializer(),snapshot))
                val state=statusBarState(snapshot)
                if(state!=lastStatus){lastStatus=state;host.statusBar(state)}
                snapshot
            }.also { d ->
                flight=d
                d.invokeOnCompletion {
                    val again=synchronized(this){flight=null;rerun.also{rerun=false}}
                    if(again) pollSoon()
                }
                d.start()
            }
        }
        return work.await()
    }
    fun pollSoon() {
        if(loop==null) return
        synchronized(this){if(flight!=null){rerun=true; return}}
        scope.launch {poll()}
    }
    fun start() {
        if(loop!=null)return
        if(!registered){ALL_HANDLER_GROUPS.forEach{it.register(this)};registered=true}
        subscription=host.settings.onDidChange{pollSoon()}
        loop=scope.launch {while(isActive){poll();delay(parseSettings(host.settings.all()).pollSeconds*1000L)}}
    }
    fun stop() {
        loop?.cancel();loop=null;flight?.cancel();subscription?.close();subscription=null
        scope.launch{taps.stopAll()}
    }
}
