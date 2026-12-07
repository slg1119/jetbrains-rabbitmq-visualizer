package io.github.slg1119.rabbitmq.domain

// Port of ui/src/watch.ts: watchlist (pinned queues) helpers shared by the poller and the handlers.
// The panel keeps the list in plugin storage under WATCHLIST_KEY; the poller reads it every poll.

import io.github.slg1119.rabbitmq.core.Config
import kotlinx.serialization.json.*

const val WATCHLIST_KEY = "watchlist"
/** Storage key of one profile's watchlist: the Default profile keeps WATCHLIST_KEY, others `watchlist:<id>`. */
fun watchlistKey(profileId: String): String = if (profileId == "default") WATCHLIST_KEY else "$WATCHLIST_KEY:$profileId"
/** Whether a storage key is some profile's watchlist. */
fun isWatchlistKey(key: String): Boolean = key == WATCHLIST_KEY || key.startsWith("$WATCHLIST_KEY:")
const val MAX_WATCHED = 50

fun watchKey(vhost: String, name: String): String = "$vhost|$name"
fun watchKey(e: WatchEntry): String = watchKey(e.vhost, e.name)

/** A positive integer JSON number, else null. */
private fun threshold(v: JsonElement?): Long? {
    val p = v as? JsonPrimitive ?: return null
    if (p.isString) return null
    val d = p.doubleOrNull ?: return null
    if (!d.isFinite() || d % 1.0 != 0.0 || d <= 0 || d > Long.MAX_VALUE.toDouble()) return null
    return d.toLong()
}

/** Validates whatever storage holds: drops malformed and duplicate entries, keeps order. */
fun parseWatchlist(value: JsonElement?): List<WatchEntry> {
    val array = value as? JsonArray ?: return emptyList()
    val seen = HashSet<String>()
    val out = mutableListOf<WatchEntry>()
    for (item in array) {
        val obj = item as? JsonObject ?: continue
        val name = (obj["name"] as? JsonPrimitive)?.takeIf { it.isString }?.content
        val vhost = (obj["vhost"] as? JsonPrimitive)?.takeIf { it.isString }?.content
        if (name.isNullOrEmpty() || vhost == null) continue
        val entry = WatchEntry(vhost.ifEmpty { "/" }, name, threshold(obj["warnAt"]), threshold(obj["dangerAt"]))
        val key = watchKey(entry)
        if (!seen.add(key)) continue
        out.add(entry)
        if (out.size >= MAX_WATCHED) break
    }
    return out
}

private fun metricValue(row: QueueRow, metric: String): Long = when (metric) {
    "ready" -> row.ready
    "unacked" -> row.unacked
    else -> row.messages
}

/** One watched queue's level from its own thresholds on the configured metric. */
fun evaluateWatched(entry: WatchEntry, row: QueueRow?, config: Config): WatchedQueue {
    val key = watchKey(entry)
    if (row == null) {
        val outside = if (config.vhost.isNotEmpty() && entry.vhost != config.vhost) " (outside vhost ${config.vhost})" else ""
        return WatchedQueue(entry.vhost, entry.name, key, null, null, "warning", listOf("${entry.name}: queue not found$outside"), emptyList(), entry.warnAt, entry.dangerAt)
    }
    val value = metricValue(row, config.metric)
    val label = METRIC_LABEL.getValue(config.metric)
    var level = "ok"
    val reasons = mutableListOf<String>()
    val danger = entry.dangerAt
    val warn = entry.warnAt
    if (danger != null && danger > 0 && value >= danger) {
        level = "danger"
        reasons.add("${entry.name}: $label ${formatInt(value)} ≥ ${formatInt(danger)}")
    } else if (warn != null && warn > 0 && value >= warn) {
        level = "warning"
        reasons.add("${entry.name}: $label ${formatInt(value)} ≥ ${formatInt(warn)}")
    }
    return WatchedQueue(entry.vhost, entry.name, key, row, value, level, reasons, emptyList(), entry.warnAt, entry.dangerAt)
}

/**
 * Adds `watched` to a fresh snapshot, looking queues up in the full raw list (not just the top
 * MAX_QUEUES, and ignoring the queue regex), and folds their levels and reasons into the overall ones.
 */
fun applyWatchlist(snapshot: Snapshot, queues: List<RawQueue>, config: Config, entries: List<WatchEntry>): Snapshot {
    if (entries.isEmpty()) return snapshot.copy(watched = emptyList())
    val wanted = entries.map(::watchKey).toSet()
    val rows = HashMap<String, QueueRow>()
    for (row in buildRows(queues, config, false)) if (row.key in wanted) rows[row.key] = row
    val watched = entries.map { evaluateWatched(it, rows[watchKey(it)], config) }
    var level = snapshot.level
    val reasons = snapshot.reasons.toMutableList()
    for (w in watched) {
        if (RANK.getValue(w.level) > RANK.getValue(level)) level = w.level
        reasons.addAll(w.reasons)
    }
    return snapshot.copy(watched = watched, level = level, reasons = reasons)
}

/** Adds a queue to the list (no-op when present); thresholds start unset. */
fun addWatch(list: List<WatchEntry>, vhost: String, name: String): List<WatchEntry> {
    if (name.isEmpty() || list.size >= MAX_WATCHED || list.any { it.vhost == vhost && it.name == name }) return list
    return list + WatchEntry(vhost, name)
}

fun removeWatch(list: List<WatchEntry>, key: String): List<WatchEntry> = list.filter { watchKey(it) != key }

/** Sets or clears (null) one threshold (`warnAt` or `dangerAt`) of one entry. */
fun setWatchThreshold(list: List<WatchEntry>, key: String, field: String, value: Long?): List<WatchEntry> = list.map {
    if (watchKey(it) != key) it
    else when (field) {
        "warnAt" -> it.copy(warnAt = value)
        "dangerAt" -> it.copy(dangerAt = value)
        else -> throw IllegalArgumentException("field must be warnAt or dangerAt")
    }
}

/** What a threshold text field holds: TS `number | undefined | null`. */
sealed interface ThresholdInput {
    /** "" or "0": the threshold is cleared (TS undefined). */
    data object Cleared : ThresholdInput
    data class Value(val value: Long) : ThresholdInput
    /** Not a non-negative whole number (TS null). */
    data object Invalid : ThresholdInput
}

private val THRESHOLD_SEPARATORS = Regex("[,_\\s]")
private val DIGITS = Regex("^\\d+$")
private const val MAX_SAFE_INTEGER = 9_007_199_254_740_991L

/** "" or "0" → Cleared; a positive integer → Value; anything else → Invalid. */
fun parseThreshold(text: String): ThresholdInput {
    val t = text.trim().replace(THRESHOLD_SEPARATORS, "")
    if (t.isEmpty()) return ThresholdInput.Cleared
    if (!DIGITS.matches(t)) return ThresholdInput.Invalid
    val n = t.toBigInteger()
    if (n.signum() == 0) return ThresholdInput.Cleared
    return if (n <= MAX_SAFE_INTEGER.toBigInteger()) ThresholdInput.Value(n.toLong()) else ThresholdInput.Invalid
}
