package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.aws.systemAwsEnv
import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.client.JdkHttpTransport
import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.CoroutineContext

private val standaloneTransport by lazy { JdkHttpTransport() }
private val standaloneClient by lazy { ManagementClient(standaloneTransport) }
private val standaloneDeps by lazy { ProviderDeps(standaloneClient, systemAwsEnv(standaloneTransport), standaloneTransport) }

private fun standaloneProvider(connection: ProfileConnection): BrokerProvider =
    createProvider(connection.active.resolved.profile as? Profile, connection, connection.aws, standaloneDeps)

data class Connection(
    val config: Config,
    val password: String,
    val readOnly: Boolean,
    val provider: BrokerProvider = RabbitProvider(standaloneClient, config, password),
) {
    override fun toString() = "Connection(${maskUrl(config.url)}, readOnly=$readOnly)"
}
interface ConnectionSource { suspend fun connection(): Connection }
class SettingsConnectionSource(private val host: Host) : ConnectionSource {
    internal suspend fun loadProfileConnection(providerFor: (ProfileConnection) -> BrokerProvider): ProfileConnection {
        val settings = host.settings.all()
        val config = parseSettings(settings)
        val password = host.secrets.get("password") ?: if (config.username == "guest") "guest" else ""
        return ProfileConnection(config, password, settings["readOnly"] == JsonPrimitive(true), Active(Resolved.Default, false, null), providerFor = providerFor)
    }

    override suspend fun connection(): Connection = loadProfileConnection(::standaloneProvider).connection
}

/** A detected workspace profile plus its password, which stays in backend memory (never logged: see toString). */
data class Detected(val profile: WorkspaceProfile, val password: String) {
    override fun toString() = "Detected(${profile.id}, ${maskUrl(profile.url)})"
}

/** The profile in use: TS `Active` of handlers/profiles.ts. */
data class Active(val resolved: Resolved, val pinned: Boolean, val detected: Detected?)

/** worker.ts `loadProfileConnection()`: the connection plus which profile it came from. */
data class ProfileConnection(
    val config: Config,
    val password: String,
    val readOnly: Boolean,
    val active: Active,
    internal val aws: AwsSecret? = null,
    private val providerFor: (ProfileConnection) -> BrokerProvider = ::standaloneProvider,
) {
    val provider: BrokerProvider by lazy { providerFor(this) }
    val connection: Connection get() = Connection(config, password, readOnly, provider)
    override fun toString() = "ProfileConnection(${config.url}, readOnly=$readOnly, ${resolvedId(active.resolved)})"
}

/** What storage holds about profiles. */
data class StoredProfiles(val profiles: List<Profile>, val activeId: String, val pinned: Boolean)

/**
 * Port of the profile half of ui/src/handlers/profiles.ts: which profile is active (saved, Default, or
 * one detected from the focused project's .env files) and its password. Installed as
 * `service.connections` by ProfileHandlers.register. `start()`/`stop()` (called by the Poller)
 * subscribe to workspace, settings and storage changes and run the startup detection.
 */
class ProfileConnectionSource(
    private val host: Host,
    private val scope: CoroutineScope,
    /** Where the .env files are read; tests pass EmptyCoroutineContext to stay on the test scheduler. */
    private val io: CoroutineContext = Dispatchers.IO
) : ConnectionSource {
    /** Called when the detected profile changes (ProfileHandlers sets it to poll soon). */
    @Volatile var onChange: () -> Unit = {}
    @Volatile private var detected: Detected? = null
    private val generation = AtomicInteger()
    private val versionCounter = AtomicLong()
    /** Bumped whenever the profile in use may have changed; the Poller does not join a poll started before. */
    val version: Long get() = versionCounter.get()
    fun bump() { versionCounter.incrementAndGet() }

    private val subscriptions = mutableListOf<AutoCloseable>()
    @Volatile private var first: Job? = null
    @Volatile private var lastDetection: Job? = null
    @Volatile private var waited = false

    /** The detected workspace profile (with its password), if any. */
    fun detected(): Detected? = detected

    suspend fun stored(): StoredProfiles {
        suspend fun get(key: String) = try { host.storage.get(key) } catch (e: CancellationException) { throw e } catch (_: Exception) { null }
        val profiles = get(PROFILES_KEY)
        val activeId = get(ACTIVE_PROFILE_KEY)
        val pinned = get(PINNED_PROFILE_KEY)
        return StoredProfiles(
            parseProfiles(profiles),
            (activeId as? JsonPrimitive)?.takeIf { it.isString }?.content ?: DEFAULT_PROFILE_ID,
            pinned == JsonPrimitive(true)
        )
    }

    private fun readEnv(path: Path): Pair<EnvVars, List<String>> {
        val parsed = mutableListOf<EnvVars>()
        val files = mutableListOf<String>()
        for (name in ENV_FILES) {
            val file = path.resolve(name)
            try {
                if (!Files.exists(file)) continue
                if (!Files.isRegularFile(file)) continue
                if (Files.size(file) > MAX_ENV_BYTES) { host.log("Skipped $name in $path: over ${MAX_ENV_BYTES / 1024} KiB"); continue }
                parsed.add(parseDotenv(String(Files.readAllBytes(file), StandardCharsets.UTF_8)))
                files.add(name)
            } catch (_: NoSuchFileException) {
            } catch (e: Exception) {
                host.log("Could not read $name in $path: ${e.javaClass.simpleName}")
            }
        }
        return mergeEnv(parsed) to files
    }

    /** Reads the focused project's .env files; null when there is nothing to use. */
    private suspend fun detect(): Detected? {
        if (host.settings.get("autoDetectEnv") == JsonPrimitive(false)) return null
        val root = host.workspaceRoot() ?: return null
        if (!isLocalWorkspace(null, root.toString())) return null
        val (vars, files) = withContext(io) { readEnv(root) }
        val broker = detectBroker(vars) ?: return null
        val workspaceName = root.fileName?.toString() ?: root.toString()
        val name = "Workspace: $workspaceName"
        return Detected(WorkspaceProfile(
            id = workspaceProfileId(broker.url, broker.vhost),
            name = name,
            url = broker.url,
            username = broker.username,
            vhost = broker.vhost,
            readOnly = isProdLike(name, broker.url),
            workspaceId = root.toString(),
            workspaceName = workspaceName,
            files = files,
            source = broker.source
        ), broker.password)
    }

    /** Re-detects for the focused project; the newest call wins, and a change calls onChange. */
    suspend fun redetect() {
        val mine = generation.incrementAndGet()
        var next: Detected? = null
        try { next = detect() }
        catch (e: CancellationException) { throw e }
        catch (e: Exception) { host.log("Workspace .env detection failed: ${e.message}") }
        if (mine != generation.get()) return
        if (next == detected) return
        detected = next
        bump()
        host.log(if (next != null) "Detected RabbitMQ ${maskUrl(next.profile.url)} from ${next.profile.files.joinToString(", ")} (${next.profile.source}) in ${next.profile.workspaceName}" else "No workspace RabbitMQ profile")
        onChange()
    }

    private fun launchRedetect(): Job = scope.launch { redetect() }.also { lastDetection = it }

    /** Subscribes and starts the startup detection. Idempotent. */
    @Synchronized fun start() {
        if (subscriptions.isNotEmpty()) return
        subscriptions.add(host.onWorkspaceChanged { launchRedetect() })
        subscriptions.add(host.settings.onDidChange { launchRedetect() })
        subscriptions.add(host.storage.onDidChange { key -> if (key in PROFILE_STORAGE_KEYS || isWatchlistKey(key)) bump() })
        first = launchRedetect()
    }

    @Synchronized fun stop() {
        generation.incrementAndGet()
        subscriptions.forEach { runCatching { it.close() } }
        subscriptions.clear()
    }

    /** Waits for the startup detection and the latest re-detection (tests, and the first poll). */
    suspend fun ready() {
        first?.join()
        lastDetection?.join()
    }

    /** The active profile. The first call waits (briefly) for the startup detection. */
    suspend fun active(): Active {
        if (!waited) {
            waited = true
            first?.let { job -> withTimeoutOrNull(FIRST_DETECTION_WAIT_MS) { job.join() } }
        }
        val (profiles, activeId, pinned) = stored()
        val d = detected
        return Active(resolveProfile(profiles, activeId, pinned, d?.profile), pinned, d)
    }

    /** The active profile's password, or null when none is stored (the caller falls back as before). */
    suspend fun password(active: Active): String? {
        val r = active.resolved
        if (r is Resolved.Workspace) return active.detected?.takeIf { it.profile.id == r.profile.id }?.password?.ifEmpty { null }
        return host.secrets.get(passwordKey(r.profile?.id ?: DEFAULT_PROFILE_ID))
    }

    /** Settings with the active profile (saved, or detected from the workspace .env) on top. */
    suspend fun loadProfileConnection(providerFor: (ProfileConnection) -> BrokerProvider = ::standaloneProvider): ProfileConnection {
        val settings = host.settings.all()
        val active = active()
        val config = applyProfile(parseSettings(settings), active.resolved)
        val profile = active.resolved.profile as? Profile
        val sqs = profile?.takeIf { profileKind(it) == SQS }
        val password = if (sqs != null) "" else password(active) ?: if (config.username == "guest") "guest" else ""
        val aws = sqs?.let { host.secrets.readAwsSecret(it) }
        val readOnly = active.resolved.profile?.readOnly ?: (settings["readOnly"] == JsonPrimitive(true))
        return ProfileConnection(config, password, readOnly, active, aws, providerFor)
    }

    override suspend fun connection(): Connection = loadProfileConnection().connection

    companion object {
        /** How long the first poll waits for the startup .env detection, so it starts on the right broker. */
        const val FIRST_DETECTION_WAIT_MS = 1500L
    }
}
