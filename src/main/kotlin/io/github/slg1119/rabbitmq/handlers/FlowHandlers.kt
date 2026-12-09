package io.github.slg1119.rabbitmq.handlers

// Port of ui/src/handlers/flow.ts: `rmq.flow`, one tick of the live flow graph. Read only: GET
// requests only. Per tick: six column-filtered lists (queues, exchanges, bindings, channels,
// connections, consumers), the overview's rates_mode at most every 30 s, and the details of at most
// 30 busy exchanges (skipped where RabbitMQ leaves them empty). Ticks never overlap: an identical ask
// joins the one in flight, any other waits for it.

import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.Connection
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.serialization.json.*

object FlowHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        val flow = FlowService({ service.connection() }, service.client, service.scope)
        service.registry.handle("rmq.flow") { input -> encodeFlowGraph(flow.tick(input)) }
    }
}

const val RATES_MODE_TTL_MS = 30_000L
const val DETAIL_CONCURRENCY = 6

class FlowService(
    private val connection: suspend () -> Connection,
    private val client: ManagementClient,
    private val scope: CoroutineScope,
    private val clock: () -> Long = System::currentTimeMillis
) {
    private data class Ask(val vhost: String?, val maxNodes: Int, val groupBy: String, val expand: List<String>)
    private data class PreviousKey(val url: String, val ask: Ask)
    private data class RatesEntry(val url: String, val mode: RatesMode, val at: Long)
    private class Counter(var n: Int)

    private val lock = Any()
    private var tail: Job? = null
    private var inFlight: Pair<Ask, CompletableDeferred<FlowGraph>>? = null
    /** Node ids kept last tick, per broker + vhost + budget + grouping/expansion (hysteresis for truncation). */
    private val previous = LinkedHashMap<PreviousKey, List<String>>()
    private var rates: RatesEntry? = null
    /** Brokers (url) whose exchange details came back empty while busy: basic rates mode. */
    private val emptyDetails = HashSet<String>()

    private suspend fun ratesModeOf(config: Config, password: String, counter: Counter): RatesMode {
        val now = clock()
        rates?.let { if (it.url == config.url && now - it.at < RATES_MODE_TTL_MS) return it.mode }
        counter.n++
        val overview = try { client.getRatesMode(config, password) as? JsonObject } catch (e: CancellationException) { throw e } catch (_: Exception) { null }
        val mode = parseRatesMode(overview?.get("rates_mode"))
        val last = rates
        if (last?.url != config.url || last.mode != mode) emptyDetails.remove(config.url)
        rates = RatesEntry(config.url, mode, now)
        return mode
    }

    private suspend fun run(ask: Ask): FlowGraph {
        val (config, password, _, provider) = connection()
        requireCapability(provider, { it.flow }, "Flow")
        val vhost = ask.vhost ?: config.vhost.ifEmpty { null }
        val counter = Counter(6)
        val (ratesMode, lists) = try {
            coroutineScope {
                val mode = async { ratesModeOf(config, password, counter) }
                val parts = listOf(
                    async { client.listFlowQueues(config, password, vhost) },
                    async { client.listFlowExchanges(config, password, vhost) },
                    async { client.listBindings(config, password, vhost) },
                    async { client.listFlowChannels(config, password, vhost) },
                    async { client.listFlowConnections(config, password, vhost) },
                    async { client.listFlowConsumers(config, password, vhost) }
                )
                mode.await() to parts.awaitAll()
            }
        } catch (e: CancellationException) { throw e } catch (e: Exception) { throw mapFlowError(e) }
        val base = normalizeFlowInput(buildJsonObject {
            listOf("queues", "exchanges", "bindings", "channels", "connections", "consumers").forEachIndexed { i, name -> put(name, lists[i]) }
            put("ratesMode", ratesMode)
        })

        // Exact edges: details of the busiest exchanges, unless this broker leaves them empty.
        var details = base.details
        var skipped = 0
        if (ratesMode != "none" && config.url !in emptyDetails) {
            val busy = busyExchanges(base.exchanges)
            skipped = busy.skipped
            counter.n += busy.pick.size
            val semaphore = Semaphore(DETAIL_CONCURRENCY)
            val raw = coroutineScope {
                busy.pick.map { e ->
                    async {
                        semaphore.withPermit {
                            try { client.getExchange(config, password, e.vhost, e.name) } catch (c: CancellationException) { throw c } catch (_: Exception) { null }
                        }
                    }
                }.awaitAll()
            }.filterIsInstance<JsonObject>()
            details = normalizeFlowInput(buildJsonObject { put("details", JsonArray(raw)) }).details
            if (busy.pick.isNotEmpty() && ratesMode != "detailed" && details.all { it.incoming.isEmpty() && it.outgoing.isEmpty() }) {
                emptyDetails.add(config.url)
                skipped = 0
            }
        }
        val key = PreviousKey(config.url, ask.copy(vhost = vhost))
        val graph = buildFlow(base.copy(details = details), FlowOptions(
            vhost = vhost,
            maxNodes = ask.maxNodes.toDouble(),
            groupBy = ask.groupBy,
            expand = ask.expand,
            metric = config.metric,
            warnAt = config.warnAt.toDouble(),
            dangerAt = config.dangerAt.toDouble(),
            dlqPattern = config.dlqPattern,
            previous = previous[key],
            detailsSkipped = skipped,
            now = clock(),
            requests = counter.n
        ))
        previous[key] = graph.nodes.filter { it.more == null }.map { it.id }
        if (previous.size > 16) previous.remove(previous.keys.first())
        return graph
    }

    /** One tick; `input` is the raw `rmq.flow` request (`{ vhost?, maxNodes?, groupBy?, expand? }` or nothing). */
    suspend fun tick(input: JsonElement?): FlowGraph {
        val fields = input as? JsonObject
        val vhostValue = fields?.get("vhost")
        if (vhostValue != null && !(vhostValue is JsonPrimitive && vhostValue.isString)) throw failure("invalid_params", "vhost must be a string.")
        val maxValue = fields?.get("maxNodes")
        if (maxValue != null && finiteNumber(maxValue) == null) throw failure("invalid_params", "maxNodes must be a number.")
        val groupValue = fields?.get("groupBy")?.takeUnless { it is JsonNull } ?: JsonPrimitive("prefix")
        if (groupValue !is JsonPrimitive || !groupValue.isString || groupValue.content !in listOf("prefix", "none"))
            throw failure("invalid_params", "groupBy must be prefix or none.")
        val expandValue = fields?.get("expand")?.takeUnless { it is JsonNull } ?: JsonArray(emptyList())
        if (expandValue !is JsonArray || expandValue.any { it !is JsonPrimitive || !it.isString })
            throw failure("invalid_params", "expand must be an array of strings.")
        val ask = Ask((vhostValue as? JsonPrimitive)?.content?.ifEmpty { null }, clampMaxNodes(finiteNumber(maxValue)),
            groupValue.content, expandValue.map { it.jsonPrimitive.content }.distinct().sorted())
        val deferred = synchronized(lock) {
            inFlight?.takeIf { it.first == ask }?.second ?: run {
                val result = CompletableDeferred<FlowGraph>()
                val entry = ask to result
                val before = tail
                inFlight = entry
                tail = result
                scope.launch {
                    before?.join()
                    val outcome = try { Result.success(run(ask)) } catch (e: Throwable) { Result.failure(e) }
                    // Cleared before the callers resume, so the next ask starts a fresh tick.
                    synchronized(lock) { if (inFlight === entry) inFlight = null }
                    outcome.fold({ result.complete(it) }, { result.completeExceptionally(it) })
                }
                result
            }
        }
        return deferred.await()
    }
}

/** Management API errors in plain words; the password never appears in them. */
fun mapFlowError(error: Throwable): RpcError {
    if (error is ApiError) {
        val s = error.status
        val code = if (s == 401 || s == 403) "not_permitted" else if (s == 400 || s == 404) "invalid_params" else "action_failed"
        val hint = when (s) {
            404 -> "not found (is the vhost right?)"
            403 -> "permission denied for this user"
            401 -> "authentication failed"
            null -> "RabbitMQ is unreachable"
            else -> "RabbitMQ returned an error"
        }
        return failure(code, "Live flow failed: $hint. ${error.message}")
    }
    return failure("action_failed", "Live flow failed: ${error.message ?: error.toString()}")
}
