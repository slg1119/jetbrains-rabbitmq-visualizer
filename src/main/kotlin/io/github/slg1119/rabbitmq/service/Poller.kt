package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.broker.BrokerProvider
import io.github.slg1119.rabbitmq.broker.RABBITMQ
import io.github.slg1119.rabbitmq.broker.SQS
import io.github.slg1119.rabbitmq.broker.SQS_CAPABILITIES
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.domain.record as recordHistory
import io.github.slg1119.rabbitmq.sqs.mapSqsError
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

/**
 * Port of worker.ts `run()`/`poll()`: profile switch (save old history, stop taps, reset stores),
 * fetch → summarize → watchlist → history + trends → status bar (with the profile prefix) →
 * `rmq.updated` → notifications → history save every 60 s. Settings changes poll (rerun if one is in
 * flight); storage changes of the watchlist/profile keys poll after 400 ms.
 */
class Poller(private val service: RabbitService) {
    @Volatile var snapshot: Snapshot = emptySnapshot(DEFAULT_CONFIG.url)
        private set
    private data class CachedNames(val names: BrokerNames, val version: Long, val expires: Long)
    @Volatile private var cachedNames: CachedNames? = null

    internal fun brokerNames(at: Long = now()): BrokerNames? = cachedNames?.takeIf {
        snapshot.status == "ok" && snapshot.broker == RABBITMQ && snapshot.profile == it.names.profile &&
            it.version == version() && at < it.expires
    }?.names

    // Loop state (guarded by `this`).
    private var active = false
    private var timer: Job? = null
    private var watchTimer: Job? = null
    private var flight: Deferred<Snapshot>? = null
    private var flightVersion = 0L
    private var rerun = false
    private val subscriptions = mutableListOf<AutoCloseable>()

    // Poll state: only run() touches these, and runs never overlap.
    @Volatile private var config: Config = DEFAULT_CONFIG
    private var lastSent: StatusBarState? = null
    private var store = emptyStore()
    private var storeLoaded = false
    private var lastSaved = 0L
    private var notifyState = initialNotifyState()
    @Volatile private var profileId = DEFAULT_PROFILE_ID
    @Volatile private var resolved: Resolved = Resolved.Default
    private var profileInfo: SnapshotProfile? = null

    private val profiles: ProfileConnectionSource? get() = service.connections as? ProfileConnectionSource
    private fun version(): Long = profiles?.version ?: 0L
    private fun now() = System.currentTimeMillis()

    /** A different profile: keep the old one's history, then start the new one's from its own key. */
    private suspend fun switchProfile(id: String) {
        if (storeLoaded && store.total.isNotEmpty() && lastSaved < store.total.last().at) saveHistory()
        profileId = id
        service.scope.launch { runCatching { service.taps.stopAll() } } // live taps belong to the old broker
        store = emptyStore(); storeLoaded = false; lastSaved = 0
        snapshot = emptySnapshot(config.url)
        notifyState = initialNotifyState()
    }

    private suspend fun run(): Snapshot {
        val startedVersion = version()
        var names: BrokerNames? = null
        var provider: BrokerProvider? = null
        var savedSqs: Profile? = null
        try {
            val pc = service.loadProfileConnection()
            resolved = pc.active.resolved
            val profile = resolved.profile as? Profile
            savedSqs = profile?.takeIf { profileKind(it) == SQS }
            config = pc.config.copy(pollSeconds = effectivePollSeconds(profileKind(profile), pc.config.pollSeconds))
            if (resolvedId(resolved) != profileId) switchProfile(resolvedId(resolved))
            val currentProfile = snapshotProfile(resolved, pc.config, pc.readOnly, pc.active.pinned, pc.active.detected?.profile)
            profileInfo = currentProfile
            val watchlist = parseWatchlist(storageGet(watchlistKey(profileId)))
            if (!storeLoaded) {
                storeLoaded = true
                store = decodeStore(storageGet(historyKey(profileId)), now())
            }
            provider = pc.provider
            val raw = provider.fetchRaw()
            if (provider.kind == RABBITMQ) {
                names = BrokerNames.from(currentProfile, config, raw.queues, service.client.exchangeNames(pc))
            }
            val queueConfig = if (provider.kind == SQS) pc.config.copy(dlqPattern = "") else pc.config
            snapshot = applyWatchlist(summarize(raw, queueConfig, snapshot.history, now()), raw.queues, queueConfig, watchlist)
            store = recordHistory(store, snapshot)
            snapshot = withTrends(snapshot, store, pc.config.metric)
        } catch (e: CancellationException) { throw e } catch (e: Exception) {
            snapshot = errorSnapshot(snapshot, config.url, when {
                provider?.kind == SQS || savedSqs != null ->
                    (mapSqsError("Poll SQS queues", e) as? RpcError)?.message ?: "SQS is unreachable"
                else -> e.message ?: "RabbitMQ is unreachable"
            }, now())
        }
        provider?.let { snapshot = snapshot.copy(broker = it.kind, capabilities = it.capabilities) }
        if (provider == null && savedSqs != null) {
            snapshot = snapshot.copy(broker = SQS, capabilities = SQS_CAPABILITIES.copy(cloudwatchRates = savedSqs.sqs?.cloudwatchRates == true))
        }
        profileInfo?.let { snapshot = snapshot.copy(profile = it) }
        cachedNames = names?.let {
            CachedNames(it, startedVersion, snapshot.fetchedAt + maxOf(30_000L, config.pollSeconds * 3000L))
        }
        val state = withProfileStatus(statusBarState(snapshot), resolved, config.url)
        if (state != lastSent) {
            try { service.host.statusBar(state); lastSent = state }
            catch (e: Exception) { service.host.log("Status bar update failed: $e") }
        }
        try { service.host.emit("rmq.updated", RmqJson.encodeToJsonElement(Snapshot.serializer(), snapshot)) }
        catch (e: Exception) { service.host.log("Panel update failed: $e") }
        val decision = decide(notifyState, snapshot, now(), config.notifyPrefs())
        notifyState = decision.state
        for (n in decision.notifications) {
            try { service.host.notify(n.title, n.body) }
            catch (e: Exception) { service.host.log("Notification failed: $e") }
        }
        if (snapshot.status == "ok" && now() - lastSaved >= HISTORY_SAVE_MS) saveHistory()
        return snapshot
    }

    private suspend fun storageGet(key: String): JsonElement? =
        try { service.host.storage.get(key) } catch (e: CancellationException) { throw e } catch (_: Exception) { null }

    private suspend fun saveHistory() {
        lastSaved = now()
        try { service.host.storage.set(historyKey(profileId), encodeStore(store)) }
        catch (e: CancellationException) { throw e }
        catch (e: Exception) { service.host.log("History save failed: $e") }
    }

    /**
     * Polls now, or joins the poll in flight. A poll started before the profile state last changed
     * (profile activated, saved, deleted, watchlist edited, workspace re-detected) is waited for and
     * followed by a fresh one, so callers always see the profile now in use.
     */
    suspend fun poll(): Snapshot {
        while (true) {
            val (work, stale) = synchronized(this) {
                val current = flight?.takeIf { !it.isCompleted }
                val v = version()
                when {
                    current != null && flightVersion == v -> current to false
                    current != null -> { rerun = true; current to true }
                    else -> start(v) to false
                }
            }
            if (!stale) return work.await()
            try { work.await() } catch (e: CancellationException) { if (!currentCoroutineContext().isActive) throw e }
        }
    }

    /** Starts a run (caller holds the lock). */
    private fun start(v: Long): Deferred<Snapshot> {
        timer?.cancel(); timer = null
        val d = service.scope.async(start = CoroutineStart.LAZY) { run() }
        flight = d
        flightVersion = v
        d.invokeOnCompletion { finished(d) }
        d.start()
        return d
    }

    private fun finished(d: Deferred<Snapshot>) {
        val again = synchronized(this) {
            if (flight === d) flight = null
            if (!active) return
            if (rerun) { rerun = false; true }
            else {
                timer?.cancel()
                timer = service.scope.launch { delay(config.pollSeconds * 1000L); poll() }
                false
            }
        }
        if (again) service.scope.launch { poll() }
    }

    /** Polls soon so the status bar and open panels see a change. */
    fun pollSoon() {
        synchronized(this) {
            if (!active) return
            if (flight?.isCompleted == false) { rerun = true; return }
        }
        service.scope.launch { poll() }
    }

    fun start() {
        synchronized(this) {
            if (active) return
            active = true
            subscriptions.add(service.host.settings.onDidChange { profiles?.bump(); pollSoon() })
            // The panel edits the watchlist; poll shortly after typing stops (the poller's own history writes are ignored).
            subscriptions.add(service.host.storage.onDidChange { key ->
                if (key != watchlistKey(profileId) && key !in PROFILE_STORAGE_KEYS) return@onDidChange
                synchronized(this) {
                    watchTimer?.cancel()
                    watchTimer = service.scope.launch { delay(WATCH_DEBOUNCE_MS); pollSoon() }
                }
            })
        }
        profiles?.start()
        service.scope.launch { poll() }
    }

    fun stop() {
        cachedNames = null
        synchronized(this) {
            if (!active) {
                // Never started (or already stopped): still drop live taps, as worker.ts deactivate does.
                service.scope.launch { runCatching { service.taps.stopAll() } }
                return
            }
            active = false
            timer?.cancel(); timer = null
            watchTimer?.cancel(); watchTimer = null
            flight?.cancel()
            subscriptions.forEach { runCatching { it.close() } }
            subscriptions.clear()
        }
        profiles?.stop()
        val unsaved = store.total.isNotEmpty() && lastSaved < store.total.last().at
        service.scope.launch {
            runCatching { service.taps.stopAll() }
            if (unsaved) saveHistory()
        }
    }

    companion object {
        const val HISTORY_SAVE_MS = 60_000L
        const val WATCH_DEBOUNCE_MS = 400L
    }
}
