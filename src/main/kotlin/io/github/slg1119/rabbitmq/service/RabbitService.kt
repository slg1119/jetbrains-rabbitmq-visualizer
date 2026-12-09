package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.broker.BrokerProvider
import io.github.slg1119.rabbitmq.broker.RabbitProvider
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.*
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

class RabbitService(val host: Host, transport: HttpTransport, val scope: CoroutineScope) {
    val registry = RequestRegistry()
    val client = ManagementClient(transport)
    private class CachedProvider(val profile: ProfileConnection, val provider: BrokerProvider)
    private val providers = mutableMapOf<String, CachedProvider>()
    var providerFactory: (ProfileConnection) -> BrokerProvider = { RabbitProvider(client, it.config, it.password) }
        get() = synchronized(providers) { field }
        set(value) = synchronized(providers) {
            providers.clear()
            field = value
        }
    var connections: ConnectionSource = SettingsConnectionSource(host)
    var streamBrowser = StreamBrowser()
    var taps: TapEngine = NoopTapEngine
    private val poller = Poller(this)
    val snapshot: Snapshot get() = poller.snapshot
    private var registered = false
    private fun providerFor(profile: ProfileConnection): BrokerProvider = synchronized(providers) {
        val id = resolvedId(profile.active.resolved)
        val cached = providers[id]
        val previous = cached?.profile
        if (previous != null && previous.config == profile.config && previous.password == profile.password &&
            previous.readOnly == profile.readOnly && previous.active.resolved == profile.active.resolved) {
            return@synchronized cached.provider
        }
        providerFactory(profile).also { providers[id] = CachedProvider(profile, it) }
    }

    internal suspend fun loadProfileConnection(): ProfileConnection = when (val source = connections) {
        is ProfileConnectionSource -> source.loadProfileConnection(::providerFor)
        is SettingsConnectionSource -> source.loadProfileConnection(::providerFor)
        else -> {
            val c = source.connection()
            ProfileConnection(c.config, c.password, c.readOnly, Active(Resolved.Default, false, null)) { c.provider }
        }
    }

    suspend fun connection(): Connection = loadProfileConnection().connection
    suspend fun <T> mutate(action: String, existing: Connection? = null, block: suspend (Connection) -> T): T {
        val connection = existing ?: connection()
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
