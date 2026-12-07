package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.ProfileConnectionSource
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.*

/** worker.ts `rmq.watchlist`: reads the active profile's watchlist, or replaces it when `entries` is given (storage only; never the broker). */
object WatchHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        service.registry.handle("rmq.watchlist") { input ->
            val profiles = service.connections as? ProfileConnectionSource
            val key = watchlistKey(profiles?.let { resolvedId(it.active().resolved) } ?: DEFAULT_PROFILE_ID)
            val entriesInput = (input as? JsonObject)?.get("entries")
            val entries = if (entriesInput == null) parseWatchlist(service.host.storage.get(key))
            else {
                if (entriesInput !is JsonArray) throw failure("invalid_params", "entries must be an array of { vhost, name, warnAt?, dangerAt? }.")
                parseWatchlist(entriesInput).also {
                    service.host.storage.set(key, RmqJson.encodeToJsonElement(ListSerializer(WatchEntry.serializer()), it))
                }
            }
            buildJsonObject { put("entries", RmqJson.encodeToJsonElement(ListSerializer(WatchEntry.serializer()), entries)) }
        }
    }
}
