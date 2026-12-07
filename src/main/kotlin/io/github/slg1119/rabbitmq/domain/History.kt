package io.github.slg1119.rabbitmq.domain

// Port of ui/src/history.ts: long trend history. The poller appends a point per successful poll,
// persists the store under HISTORY_KEY (so trends survive restarts) and puts bucketed series in the snapshot.

import kotlinx.serialization.json.*
import kotlin.math.floor
import kotlin.math.min

const val HISTORY_KEY = "history"
/** Storage key of one profile's history: the Default profile keeps HISTORY_KEY, others `history:<id>`. */
fun historyKey(profileId: String): String = if (profileId == "default") HISTORY_KEY else "$HISTORY_KEY:$profileId"
/** Widest sparkline, in characters (one bucket each). */
const val TREND_WIDTH = 60
const val SPARK_WIDTH = 30

/**
 * Downsampling: points newer than `recentMs` keep one per `recentBucketMs`, older ones one per
 * `bucketMs`, nothing older than `maxAgeMs`, and at most `cap` points (oldest dropped).
 */
data class Scheme(val recentMs: Long, val recentBucketMs: Long, val bucketMs: Long, val maxAgeMs: Long, val cap: Int)
/** Totals: the last hour at poll resolution (≥ 5 s apart: 720 points), then 1/min to 24 h (1,380). */
val TOTAL_SCHEME = Scheme(recentMs = 3_600_000, recentBucketMs = 5_000, bucketMs = 60_000, maxAgeMs = 86_400_000, cap = 2_100)
/** Each watched queue: the last hour at 30 s (120 points), then 1/min to 24 h (1,380). */
val QUEUE_SCHEME = Scheme(recentMs = 3_600_000, recentBucketMs = 30_000, bucketMs = 60_000, maxAgeMs = 86_400_000, cap = 1_500)

data class HistoryStore(val total: List<TrendPoint>, val queues: Map<String, List<TrendPoint>>)
fun emptyStore(): HistoryStore = HistoryStore(emptyList(), emptyMap())

/** Keeps the last point of each bucket; idempotent, so applying it every poll is safe. */
fun downsample(points: List<TrendPoint>, now: Long, scheme: Scheme): List<TrendPoint> {
    val oldest = now - scheme.maxAgeMs
    val recent = now - scheme.recentMs
    val out = ArrayList<TrendPoint>()
    var lastSize = -1L
    var lastIndex = Long.MIN_VALUE
    for (p in points) {
        if (p.at < oldest || p.at > now) continue
        val size = if (p.at >= recent) scheme.recentBucketMs else scheme.bucketMs
        val index = Math.floorDiv(p.at, size)
        if (size == lastSize && index == lastIndex) out[out.size - 1] = p else out.add(p)
        lastSize = size
        lastIndex = index
    }
    return if (out.size > scheme.cap) out.subList(out.size - scheme.cap, out.size).toList() else out
}

fun appendPoint(points: List<TrendPoint>, point: TrendPoint, scheme: Scheme): List<TrendPoint> =
    downsample(points.filter { it.at < point.at } + point, point.at, scheme)

fun totalPoint(s: Snapshot): TrendPoint {
    val t = s.totals
    return TrendPoint(s.fetchedAt, t.messages, t.ready, t.unacked, t.publishRate, t.deliverRate, t.consumers)
}

fun queuePoint(row: QueueRow, at: Long): TrendPoint =
    TrendPoint(at, row.messages, row.ready, row.unacked, row.publishRate, row.deliverRate, row.consumers)

/** Adds a successful snapshot's points; queues no longer watched lose their history. */
fun record(store: HistoryStore, s: Snapshot): HistoryStore {
    if (s.status != "ok") return store
    val queues = LinkedHashMap<String, List<TrendPoint>>()
    for (w in s.watched) {
        val previous = store.queues[w.key] ?: emptyList()
        val row = w.row
        queues[w.key] = if (row != null) appendPoint(previous, queuePoint(row, s.fetchedAt), QUEUE_SCHEME) else downsample(previous, s.fetchedAt, QUEUE_SCHEME)
    }
    return HistoryStore(appendPoint(store.total, totalPoint(s), TOTAL_SCHEME), queues)
}

/** JS `Math.round(n * 100) / 100`. */
private fun round2(n: Double): Double = floor(n * 100 + 0.5) / 100

/** A point's value for one trend metric. */
fun TrendPoint.metric(m: TrendMetric): Double = when (m) {
    "messages" -> messages.toDouble()
    "ready" -> ready.toDouble()
    "unacked" -> unacked.toDouble()
    "publishRate" -> publishRate
    "deliverRate" -> deliverRate
    "consumers" -> consumers.toDouble()
    else -> throw IllegalArgumentException("Unknown trend metric $m")
}

/** Points within (now - rangeMs, now], averaged into at most `width` equal time buckets. */
fun trendRange(points: List<TrendPoint>, rangeMs: Long, now: Long, width: Int = TREND_WIDTH, metrics: List<TrendMetric> = TREND_METRICS): TrendRange {
    val from = now - rangeMs
    val inRange = points.filter { it.at > from && it.at <= now }
    val bucketMs = rangeMs.toDouble() / width
    val buckets = ArrayList<MutableList<TrendPoint>>()
    if (inRange.size <= width) for (p in inRange) buckets.add(mutableListOf(p))
    else {
        var current = -1
        for (p in inRange) {
            val index = min(width - 1, floor((p.at - from) / bucketMs).toInt())
            if (index != current) { buckets.add(mutableListOf()); current = index }
            buckets[buckets.size - 1].add(p)
        }
    }
    val series = LinkedHashMap<TrendMetric, TrendSeries>()
    for (m in metrics) {
        val raw = inRange.map { it.metric(m) }
        series[m] = TrendSeries(
            values = buckets.map { b -> round2(b.sumOf { it.metric(m) } / b.size) },
            min = raw.minOrNull() ?: 0.0,
            max = raw.maxOrNull() ?: 0.0,
            first = raw.firstOrNull() ?: 0.0,
            current = raw.lastOrNull() ?: 0.0
        )
    }
    return TrendRange(from, now, inRange.size, series)
}

fun buildTrends(points: List<TrendPoint>, now: Long): Trends {
    val out = LinkedHashMap<TrendRangeId, TrendRange>()
    for ((id, range) in TREND_RANGES) out[id] = trendRange(points, range, now)
    return out
}

/**
 * Adds trends and each watched queue's mini sparkline (last hour, threshold metric) to a snapshot.
 * Model.kt types `WatchedQueue.spark` as List<Long>, so the bucket averages are rounded to whole numbers.
 */
fun withTrends(s: Snapshot, store: HistoryStore, metric: ThresholdMetric, now: Long = s.fetchedAt): Snapshot {
    if (store.total.isEmpty()) return s
    return s.copy(
        trends = buildTrends(store.total, now),
        watched = s.watched.map { w ->
            val values = trendRange(store.queues[w.key] ?: emptyList(), TREND_RANGES.getValue("1h"), now, SPARK_WIDTH, listOf(metric)).series.getValue(metric).values
            w.copy(spark = values.map { Math.round(it) })
        }
    )
}

// ---------------------------------------------------------------------------
// Storage format: compact tuples [at, messages, ready, unacked, publishRate, deliverRate, consumers].

private fun num(n: Long): JsonPrimitive = JsonPrimitive(n)
/** Whole doubles are written as integers, as JSON.stringify does. */
private fun num(n: Double): JsonPrimitive = if (n % 1.0 == 0.0 && kotlin.math.abs(n) < 9.007199254740992E15) JsonPrimitive(n.toLong()) else JsonPrimitive(n)

private fun toTuple(p: TrendPoint): JsonArray = JsonArray(listOf(num(p.at), num(p.messages), num(p.ready), num(p.unacked), num(round2(p.publishRate)), num(round2(p.deliverRate)), num(p.consumers)))

private fun fromTuples(value: JsonElement?): List<TrendPoint> {
    val array = value as? JsonArray ?: return emptyList()
    val out = ArrayList<TrendPoint>()
    for (t in array) {
        val tuple = t as? JsonArray ?: continue
        if (tuple.size < 7) continue
        val numbers = tuple.take(7).map { (it as? JsonPrimitive)?.takeIf { p -> !p.isString }?.doubleOrNull }
        if (numbers.any { it == null || !it.isFinite() }) continue
        val n = numbers.map { it!! }
        val at = n[0].toLong()
        if (out.isNotEmpty() && at <= out.last().at) continue
        out.add(TrendPoint(at, n[1].toLong(), n[2].toLong(), n[3].toLong(), n[4], n[5], n[6].toLong()))
    }
    return out
}

/** `{ v: 1, total: Tuple[], queues: Record<string, Tuple[]> }`. */
fun encodeStore(store: HistoryStore): JsonObject = buildJsonObject {
    put("v", 1)
    put("total", JsonArray(store.total.map(::toTuple)))
    put("queues", buildJsonObject { for ((key, points) in store.queues) put(key, JsonArray(points.map(::toTuple))) })
}

/** Reads what storage holds, dropping anything malformed, and re-applies the schemes at `now`. */
fun decodeStore(value: JsonElement?, now: Long): HistoryStore {
    val obj = value as? JsonObject ?: return emptyStore()
    val v = obj["v"] as? JsonPrimitive
    if (v == null || v.isString || v.doubleOrNull != 1.0) return emptyStore()
    val queues = LinkedHashMap<String, List<TrendPoint>>()
    val stored = obj["queues"]
    if (stored is JsonObject) for ((key, points) in stored) queues[key] = downsample(fromTuples(points), now, QUEUE_SCHEME)
    return HistoryStore(downsample(fromTuples(obj["total"]), now, TOTAL_SCHEME), queues)
}
