package io.github.slg1119.rabbitmq.handlers

// Port of ui/src/handlers/tap.ts: the live tap requests (rmq.tap.*). Starting a tap declares a
// queue, so it is refused while readOnly; poll and stop only touch the tap's own orca.tap.* queue
// and always work, so a tap can be cleaned up after readOnly comes on.

import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.client.ApiError
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.*

/**
 * The service's tap engine (installed as `service.taps`). Created on first use, so the panel
 * handlers, the MCP tools and `RabbitService.stop()` share one set of taps.
 */
val RabbitService.tapEngine: DefaultTapEngine
    get() = synchronized(this) {
        (taps as? DefaultTapEngine) ?: DefaultTapEngine(scope, log = { host.log(it) }).also { taps = it }
    }

object TapHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        val engine = service.tapEngine
        service.registry.handle("rmq.tap.start") { input ->
            val target = normalizeTarget(input)
            val (config, password, readOnly, provider) = service.connection()
            requireCapability(provider, { it.tap }, "Taps")
            if (readOnly) throw tapError("not_permitted", "Live tap is disabled: the RabbitMQ Visualizer readOnly setting is on (a tap declares a temporary queue).")
            val started = try { engine.start(target, clientApi(service.client, config, password)) } catch (e: CancellationException) { throw e } catch (e: Exception) { throw tapFailure("Live tap", e) }
            encodeTap(TapStartResult.serializer(), started)
        }
        service.registry.handle("rmq.tap.poll") { input ->
            val id = tapId(input)
            val max = finiteNumber((input as? JsonObject)?.get("max"))
            val polled = try { engine.poll(id, max) } catch (e: CancellationException) { throw e } catch (e: Exception) { throw tapFailure("Live tap poll", e) }
            encodeTap(TapPollResult.serializer(), polled)
        }
        service.registry.handle("rmq.tap.stop") { input ->
            val stopped = try { engine.stop(tapId(input)) } catch (e: CancellationException) { throw e } catch (e: Exception) { throw tapFailure("Stopping the live tap", e) }
            encodeTap(TapOk.serializer(), stopped)
        }
        service.registry.handle("rmq.tap.list") { encodeTap(TapList.serializer(), engine.list()) }
    }
}

private val KNOWN = setOf("not_permitted", "unsupported", "limit", "not_found", "invalid_params")

/** Management API errors in plain words; the tap's own coded errors pass through. */
fun tapFailure(action: String, error: Throwable): RpcError {
    if (error is RpcError && error.code in KNOWN) return error
    if (error is ApiError) {
        val s = error.status
        val hint = when (s) {
            404 -> "not found"
            403 -> "permission denied for this user (a tap needs configure, write and read on the vhost)"
            401 -> "authentication failed"
            400 -> "rejected by RabbitMQ"
            null -> "RabbitMQ is unreachable"
            else -> "RabbitMQ returned an error"
        }
        val code = if (s == 404) "not_found" else if (s == 401 || s == 403) "not_permitted" else "action_failed"
        return RpcError(code, "$action failed: $hint. ${error.message}")
    }
    // The bridge only carries RpcErrors; anything else keeps its message under action_failed.
    if (error is RpcError) return error
    return RpcError("action_failed", error.message ?: error.toString())
}

private fun tapId(input: JsonElement?): String {
    val id = (input as? JsonObject)?.get("tapId")
    if (!(id is JsonPrimitive && id.isString) || id.content.isEmpty()) throw tapError("invalid_params", "tapId must be a non-empty string.")
    return id.content
}
