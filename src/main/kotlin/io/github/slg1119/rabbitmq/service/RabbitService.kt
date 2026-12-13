package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.aws.AwsEnv
import io.github.slg1119.rabbitmq.aws.systemAwsEnv
import io.github.slg1119.rabbitmq.broker.BrokerProvider
import io.github.slg1119.rabbitmq.broker.ProviderDeps
import io.github.slg1119.rabbitmq.broker.createProvider
import io.github.slg1119.rabbitmq.broker.probeSqsProfile
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.*
import io.github.slg1119.rabbitmq.sqs.mapSqsError
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

class RabbitService(
    val host: Host,
    transport: HttpTransport,
    val scope: CoroutineScope,
    awsEnvironment: (suspend (String, String) -> String?) -> AwsEnv = { systemAwsEnv(transport, it) },
) {
    val registry = RequestRegistry()
    val client = ManagementClient(transport)
    internal val mfaPrompts = MfaPrompts(host, scope)
    private val providerDeps = ProviderDeps(client, awsEnvironment(mfaPrompts::ask), transport)
    @Volatile internal var sqsTester: (suspend (Profile, AwsSecret?) -> SqsTestResult)? = { profile, aws ->
        try {
            SqsTestResult.Success(probeSqsProfile(profile, aws, providerDeps))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            val mapped = mapSqsError("Test SQS connection", e) as? RpcError
            SqsTestResult.Failure(mapped?.message ?: "SQS connection test failed.")
        }
    }

    private class CachedProvider(val profile: ProfileConnection, val provider: BrokerProvider)
    private val providers = mutableMapOf<String, CachedProvider>()
    var providerFactory: (ProfileConnection) -> BrokerProvider = { connection ->
        createProvider(connection.active.resolved.profile as? Profile, connection, connection.aws, providerDeps)
    }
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
    internal val brokerNames: BrokerNames? get() = poller.brokerNames()
    private var registered = false
    private fun providerFor(profile: ProfileConnection): BrokerProvider = synchronized(providers) {
        val id = resolvedId(profile.active.resolved)
        val cached = providers[id]
        val previous = cached?.profile
        if (previous != null && previous.config == profile.config && previous.password == profile.password &&
            previous.aws == profile.aws && previous.readOnly == profile.readOnly &&
            previous.active.resolved == profile.active.resolved) {
            return@synchronized cached.provider
        }
        providers.remove(id)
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
        if (connection.readOnly) throw failure("not_permitted", "$action is disabled: the Queue Visualizer readOnly setting is on.")
        try { return block(connection) } catch(e: CancellationException) {throw e} catch(e: Exception){throw mapError(action,e)} finally {pollSoon()}
    }
    suspend fun poll(): Snapshot = poller.poll()
    fun pollSoon() = poller.pollSoon()
    fun start() {
        if(!registered){ALL_HANDLER_GROUPS.forEach{it.register(this)};registered=true}
        poller.start(); io.github.slg1119.rabbitmq.mcp.startMcp(this)
    }
    fun stop() {
        io.github.slg1119.rabbitmq.mcp.stopMcp(this)
        poller.stop()
        mfaPrompts.cancelAll()
        synchronized(providers) { providers.clear() }
    }
}
