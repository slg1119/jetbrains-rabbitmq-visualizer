package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/** Port of ui/src/watch.test.ts. */
class WatchTest {
    private val big = (0 until MAX_QUEUES + 50).map { RawQueue(name = "bulk-$it", vhost = "/", messages = 1000L + it, consumers = 1) }
    private fun raw(extra: List<RawQueue> = emptyList()) = RawData(RawOverview(), big + extra, emptyList())

    @Test fun `parseWatchlist keeps valid unique entries in order`() {
        val list = parseWatchlist(Json.parseToJsonElement("""[
            {"vhost":"/","name":"orders","warnAt":10,"dangerAt":0},
            {"vhost":"/","name":"orders"},
            {"vhost":"","name":"payments","warnAt":2.5},
            {"name":"no-vhost"}, null, "x", {"vhost":"/","name":""}
        ]"""))
        assertEquals(listOf(WatchEntry("/", "orders", warnAt = 10), WatchEntry("/", "payments")), list)
        assertEquals(emptyList<WatchEntry>(), parseWatchlist(JsonNull))
        assertEquals(emptyList<WatchEntry>(), parseWatchlist(null))
        assertEquals(emptyList<WatchEntry>(), parseWatchlist(Json.parseToJsonElement("""{"a":1}""")))
    }

    @Test fun `watched queues are found outside the top list and their thresholds feed the overall level`() {
        val config = DEFAULT_CONFIG.copy(warnAt = 0, dangerAt = 0, queueFilter = "^bulk")
        val extra = listOf(RawQueue(name = "tiny", vhost = "/", messages = 3, messages_ready = 2, messages_unacknowledged = 1, consumers = 0))
        val base = summarize(raw(extra), config, emptyList(), 1)
        assertFalse(base.queues.any { it.name == "tiny" })
        assertEquals("ok", base.level)
        val s = applyWatchlist(base, raw(extra).queues, config, listOf(WatchEntry("/", "tiny", warnAt = 2), WatchEntry("/", "gone")))
        assertEquals(2, s.watched.size)
        assertEquals(2L, s.watched[0].row?.ready)
        assertEquals(3L, s.watched[0].value)
        assertEquals("warning", s.watched[0].level)
        assertNull(s.watched[1].row)
        assertTrue(Regex("gone: queue not found").containsMatchIn(s.watched[1].reasons[0]))
        assertEquals("warning", s.level)
        assertEquals(2, s.reasons.size)
        val danger = applyWatchlist(base, raw(extra).queues, config, listOf(WatchEntry("/", "tiny", dangerAt = 3)))
        assertEquals("danger", danger.level)
        assertEquals("danger", statusBarState(danger).tone)
        assertEquals("ok", applyWatchlist(base, raw(extra).queues, config.copy(metric = "ready"), listOf(WatchEntry("/", "tiny", dangerAt = 3))).level)
    }

    @Test fun `status bar shows watched queues first and stays short`() {
        val config = DEFAULT_CONFIG.copy(warnOnDlq = false)
        val extra = listOf(RawQueue(name = "orders", vhost = "/", messages = 120, consumers = 1), RawQueue(name = "payments", vhost = "/", messages = 3, consumers = 1), RawQueue(name = "jobs.dlq", vhost = "/", messages = 1500))
        val base = summarize(raw(extra), config, emptyList(), 1)
        val s = applyWatchlist(base, raw(extra).queues, config, listOf(WatchEntry("/", "orders"), WatchEntry("/", "payments")))
        val state = statusBarState(s)
        assertEquals("orders 120 · payments 3 · DLQ 1.5k", state.text)
        assertTrue(Regex("^Watched:\n  orders  R 0 · U 0 · C 1\n  payments").containsMatchIn(state.tooltip))
        assertTrue(Regex("^\\d[\\d.]*k msgs").containsMatchIn(statusBarState(base).text))
        val many = applyWatchlist(base, raw(extra).queues, config, listOf("orders", "payments", "bulk-1", "bulk-2", "bulk-3", "bulk-4").map { WatchEntry("/", it) })
        val text = statusBarState(many).text
        assertTrue(text.length <= STATUS_TEXT_MAX)
        assertTrue(Regex("^orders 120 · payments 3 · .*\\+\\d more · DLQ 1\\.5k$").matches(text), text)
        val long = watchedText(listOf(many.watched[0].copy(name = "orders.events.processing.with.a.very.long.suffix", value = 0)), "DLQ 2")
        assertTrue(long.length <= STATUS_TEXT_MAX)
        assertTrue(long.contains("…"))
    }

    @Test fun `list editing helpers`() {
        var list = addWatch(emptyList(), "/", "orders")
        list = addWatch(list, "/", "orders")
        list = addWatch(list, "other", "orders")
        assertEquals(2, list.size)
        list = setWatchThreshold(list, "/|orders", "warnAt", 50)
        assertEquals(WatchEntry("/", "orders", warnAt = 50), list[0])
        list = setWatchThreshold(list, "/|orders", "warnAt", null)
        assertEquals(WatchEntry("/", "orders"), list[0])
        assertEquals(listOf("other|orders"), removeWatch(list, watchKey(list[0])).map(::watchKey))
        assertEquals(ThresholdInput.Cleared, parseThreshold(""))
        assertEquals(ThresholdInput.Cleared, parseThreshold("0"))
        assertEquals(ThresholdInput.Value(1500), parseThreshold("1,500"))
        assertEquals(ThresholdInput.Invalid, parseThreshold("abc"))
        assertEquals(ThresholdInput.Invalid, parseThreshold("-3"))
    }
}
