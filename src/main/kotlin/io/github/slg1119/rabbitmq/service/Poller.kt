package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.*
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

class Poller(private val service: RabbitService) {
    @Volatile var snapshot: Snapshot = emptySnapshot(DEFAULT_CONFIG.url)
        private set
    private var loop: Job? = null
    private var flight: Deferred<Snapshot>? = null
    private var subscription: AutoCloseable? = null
    private var rerun = false
    private var lastStatus: StatusBarState? = null
    suspend fun poll(): Snapshot {
        val work = synchronized(this) {
            flight ?: service.scope.async(start = CoroutineStart.LAZY) {
                try {
                    val c = service.connection()
                    snapshot = summarize(service.client.fetchRaw(c.config,c.password), c.config, snapshot.history,System.currentTimeMillis())
                } catch(e: CancellationException){throw e} catch(e: Exception) {
                    snapshot = errorSnapshot(snapshot,snapshot.url,e.message ?: "RabbitMQ is unreachable",System.currentTimeMillis())
                }
                service.host.emit("rmq.updated",RmqJson.encodeToJsonElement(Snapshot.serializer(),snapshot))
                val state=statusBarState(snapshot)
                if(state!=lastStatus){lastStatus=state;service.host.statusBar(state)}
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
        service.scope.launch {poll()}
    }
    fun start() {
        if(loop!=null)return

        subscription=service.host.settings.onDidChange{pollSoon()}
        loop=service.scope.launch {while(isActive){poll();delay(parseSettings(service.host.settings.all()).pollSeconds*1000L)}}
    }
    fun stop() {
        loop?.cancel();loop=null;flight?.cancel();subscription?.close();subscription=null
        service.scope.launch{service.taps.stopAll()}
    }
}
