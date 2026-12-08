package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*
import java.time.Instant
import java.text.Collator
import java.util.Locale

/** Compute an aggregate over the latest death entry, ignoring malformed metadata. */
fun summarizeDeaths(messages: List<PeekMessage>): JsonObject {
    val reasons = mutableMapOf<String, Long>()
    data class Source(var count: Long = 0, val keys: MutableSet<String> = sortedSetOf())
    val sources = mutableMapOf<Pair<String, String>, Source>()
    var oldest: Double? = null
    var newest: Double? = null
    var total = 0L
    fun JsonElement?.str() = (this as? JsonPrimitive)?.takeIf { it.isString }?.content
    fun JsonElement?.num() = (this as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull?.takeIf { it.isFinite() }
    fun time(value: JsonElement?): Double? {
        value.num()?.let { if (it >= 0) return if (it < 1e12) it * 1000 else it }
        val s = value.str() ?: return null
        if (!Regex("^\\d{4}-\\d{2}-\\d{2}T").containsMatchIn(s)) return null
        return runCatching { Instant.parse(s).toEpochMilli().toDouble() }.getOrNull()
    }
    for (message in messages) {
        val props = message.properties
        val deaths = (props["headers"] as? JsonObject)?.get("x-death") as? JsonArray
        val death = deaths?.firstOrNull() as? JsonObject ?: continue
        val count = death["count"].num()?.takeIf { it > 0 && it <= 9007199254740991.0 && it % 1 == 0.0 }?.toLong() ?: continue
        val queue = death["queue"].str()?.takeIf { it.isNotEmpty() } ?: continue
        val reason = death["reason"].str()?.takeIf { it.isNotEmpty() } ?: continue
        val type = if (reason in setOf("rejected", "expired", "maxlen", "delivery_limit")) reason else "other"
        reasons.merge(type, count, Long::plus)
        total += count
        val source = sources.getOrPut(queue to (death["exchange"].str() ?: "")) { Source() }
        source.count += count
        source.keys.addAll((death["routing-keys"] as? JsonArray).orEmpty().mapNotNull { it.str() })
        val ms = time(death["time"]) ?: time(props["timestamp"])
        if (ms != null) {
            oldest = minOf(oldest ?: ms, ms)
            newest = maxOf(newest ?: ms, ms)
        }
    }
    val collator = Collator.getInstance(Locale.ROOT)
    return buildJsonObject {
        put("reasons", JsonArray(reasons.entries.sortedWith(compareByDescending<Map.Entry<String, Long>> { it.value }.thenComparator { a, b -> collator.compare(a.key, b.key) }).map {
            buildJsonObject { put("reason", it.key); put("count", it.value) }
        }))
        put("sources", JsonArray(sources.entries.sortedWith(compareByDescending<Map.Entry<Pair<String, String>, Source>> { it.value.count }.thenComparator { a, b ->
            collator.compare(a.key.first, b.key.first).takeIf { it != 0 } ?: collator.compare(a.key.second, b.key.second)
        }).map {
            buildJsonObject { put("queue", it.key.first); put("exchange", it.key.second); put("count", it.value.count)
                put("routingKeys", JsonArray(it.value.keys.map(::JsonPrimitive))) }
        }))
        fun numeric(value: Double?): JsonElement = value?.let { if (it % 1 == 0.0 && it < Long.MAX_VALUE) JsonPrimitive(it.toLong()) else JsonPrimitive(it) } ?: JsonNull
        put("oldest", numeric(oldest)); put("newest", numeric(newest)); put("total", total)
    }
}

/** A bounded preview from the same requeued sample; no independent fetch. */
fun deathPreviews(messages: List<PeekMessage>): JsonObject {
    fun JsonElement?.str() = (this as? JsonPrimitive)?.takeIf { it.isString }?.content
    fun JsonElement?.num() = (this as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull?.takeIf { it.isFinite() }
    fun time(value: JsonElement?): Double? {
        value.num()?.let { if (it >= 0) return if (it < 1e12) it * 1000 else it }
        val s = value.str() ?: return null
        if (!Regex("^\\d{4}-\\d{2}-\\d{2}T").containsMatchIn(s)) return null
        return runCatching { Instant.parse(s).toEpochMilli().toDouble() }.getOrNull()
    }
    val sourceMatches = linkedMapOf<String, Long>()
    data class Latest(val id: String, val reason: String, val preview: String, val time: Double?)
    val latest = messages.mapIndexedNotNull { i, message ->
        val props = message.properties
        val death = ((props["headers"] as? JsonObject)?.get("x-death") as? JsonArray)?.firstOrNull() as? JsonObject
        death?.get("queue").str()?.let { sourceMatches.merge(it, 1L, Long::plus) }
        val reason = death?.get("reason").str() ?: return@mapIndexedNotNull null
        Latest(props["message_id"].str() ?: "#${i + 1}",
            if (reason in setOf("rejected", "expired", "maxlen", "delivery_limit")) reason else "other",
            message.payload.replace(Regex("\\s+"), " ").take(180), time(death?.get("time")) ?: time(props["timestamp"]))
    }.sortedByDescending { it.time ?: 0.0 }.take(3)
    return buildJsonObject {
        put("latest", JsonArray(latest.map { l -> buildJsonObject {
            put("id", l.id); put("reason", l.reason); put("preview", l.preview)
            put("time", l.time?.let { if (it % 1 == 0.0) JsonPrimitive(it.toLong()) else JsonPrimitive(it) } ?: JsonNull)
        } }))
        put("sampled", messages.size)
        put("sourceMatches", JsonObject(sourceMatches.mapValues { JsonPrimitive(it.value) }))
    }
}
