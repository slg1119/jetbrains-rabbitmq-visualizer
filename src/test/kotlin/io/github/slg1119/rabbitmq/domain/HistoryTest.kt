package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** Port of ui/src/history.test.ts. */
class HistoryTest {
    private fun point(at: Long, messages: Long = 0) = TrendPoint(at, messages, messages, 0, 1.234, 0.0, 1)
    private val HOUR = 3_600_000L
    private val DAY = 24 * HOUR

    @Test fun `downsample keeps the last hour at 5 s, then one point per minute up to 24 h`() {
        val now = 2 * DAY
        val points = mutableListOf<TrendPoint>()
        var at = now - 30 * HOUR
        while (at <= now) { points.add(point(at)); at += 2_000 }
        val out = downsample(points, now, TOTAL_SCHEME)
        assertTrue(out[0].at >= now - DAY)
        val recent = out.filter { it.at >= now - HOUR }
        assertTrue(recent.size in 719..721, "${recent.size}")
        val older = out.filter { it.at < now - HOUR }
        assertTrue(older.size in 1379..1381, "${older.size}")
        assertTrue(out.size <= TOTAL_SCHEME.cap)
        assertEquals(out, downsample(out, now, TOTAL_SCHEME))
        val queue = downsample(points, now, QUEUE_SCHEME)
        assertTrue(queue.size <= QUEUE_SCHEME.cap)
        assertTrue(queue.filter { it.at >= now - HOUR }.size <= 121)
    }

    @Test fun `cap drops the oldest points`() {
        val points = (0 until 50).map { point(it * 1000L) }
        val out = downsample(points, 50_000, Scheme(recentMs = HOUR, recentBucketMs = 1, bucketMs = 1, maxAgeMs = DAY, cap = 10))
        assertEquals(points.takeLast(10).map { it.at }, out.map { it.at })
        assertEquals(7L, appendPoint(out, point(49_000, 7), TOTAL_SCHEME).last().messages)
    }

    @Test fun `trendRange buckets to at most 60 values with min, max, first and current`() {
        val now = HOUR
        val points = (0 until 720).map { point(it * 5_000L + 5_000, it.toLong()) }
        val r = trendRange(points, HOUR, now)
        assertEquals(720, r.points)
        assertEquals(TREND_WIDTH, r.series.getValue("messages").values.size)
        assertEquals(0.0, r.series.getValue("messages").min)
        assertEquals(719.0, r.series.getValue("messages").max)
        assertEquals(0.0, r.series.getValue("messages").first)
        assertEquals(719.0, r.series.getValue("messages").current)
        assertEquals(1.23, r.series.getValue("publishRate").values[0])
        val five = buildTrends(points, now).getValue("5m")
        assertEquals(60, five.points)
        assertEquals(660.0, five.series.getValue("messages").first)
        val empty = trendRange(emptyList(), HOUR, now)
        assertEquals(TrendSeries(emptyList(), 0.0, 0.0, 0.0, 0.0), empty.series.getValue("ready"))
    }

    @Test @DisplayName("record, encode and decode round-trip; watched queues keep their own history") fun `record, encode and decode round-trip - watched queues keep their own history`() {
        val queue = RawQueue(name = "orders", vhost = "/", messages = 5, consumers = 1)
        val raw = RawData(RawOverview(), listOf(queue), emptyList())
        var store = emptyStore()
        var s = summarize(raw, DEFAULT_CONFIG, emptyList(), 1_000)
        for (i in 0 until 4) {
            val q = queue.copy(messages = 5L + i)
            s = applyWatchlist(summarize(raw.copy(queues = listOf(q)), DEFAULT_CONFIG, emptyList(), 1_000L + i * 30_000), listOf(q), DEFAULT_CONFIG, listOf(WatchEntry("/", "orders")))
            store = record(store, s)
        }
        assertEquals(4, store.total.size)
        assertEquals(4, store.queues.getValue("/|orders").size)
        val withT = withTrends(s, store, "messages")
        assertEquals(listOf(5.0, 6.0, 7.0, 8.0), withT.watched[0].spark)
        assertEquals(8.0, withT.trends?.get("1h")?.series?.get("messages")?.current)
        val stored = Json.parseToJsonElement(encodeStore(store).toString())
        assertEquals(JsonPrimitive(1), stored.jsonObject["v"])
        assertEquals(store, decodeStore(stored, s.fetchedAt))
        assertEquals(emptyStore(), decodeStore(Json.parseToJsonElement("""{"v":2}"""), 0))
        assertEquals(listOf(5L), decodeStore(Json.parseToJsonElement("""{"v":1,"total":[[1,2],"x",[5,1,1,0,0,0,1]],"queues":[]}"""), 10).total.map { it.at })
        val unwatched = record(store, s.copy(watched = emptyList()))
        assertEquals(emptyList<String>(), unwatched.queues.keys.toList())
    }
}
