package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** Port of ui/src/notify.test.ts. */
class NotifyTest {
    private val all = NotifyPrefs(notifyLevel = true, notifyDlq = true, notifyWatch = true)
    private val base = summarize(RawData(RawOverview(), emptyList(), emptyList()), DEFAULT_CONFIG, emptyList(), 0)
    private fun snap(level: String, dlq: Long = 0, watched: List<WatchedQueue> = emptyList()) =
        base.copy(level = level, reasons = if (level == "ok") emptyList() else listOf("level $level"), dlq = QueueCount(if (dlq > 0) 1 else 0, dlq), watched = watched)
    private fun watchedQueue(consumers: Long, level: String = "ok") = WatchedQueue(
        vhost = "/", name = "orders", key = "/|orders", value = 10, level = level, reasons = if (level == "ok") emptyList() else listOf("orders: Messages 10 ≥ 5"), spark = emptyList(),
        row = QueueRow("/|orders", "orders", "/", 10, 9, 1, consumers, "running", 0.0, 0.0, false)
    )

    private data class Run(val kinds: List<List<String>>, val state: NotifyState, val titles: List<String>)
    /** Runs the snapshots one poll (5 s) apart and returns the kinds notified at each poll. */
    private fun run(snaps: List<Snapshot>, prefs: NotifyPrefs = all, start: NotifyState = initialNotifyState(), t0: Long = 1_000_000): Run {
        var state = start
        val kinds = mutableListOf<List<String>>()
        val titles = mutableListOf<String>()
        snaps.forEachIndexed { i, s ->
            val d = decide(state, s, t0 + i * 5_000L, prefs)
            state = d.state
            kinds.add(d.notifications.map { it.kind })
            titles.addAll(d.notifications.map { it.title })
        }
        return Run(kinds, state, titles)
    }

    @Test fun `the first poll only records a baseline`() {
        assertEquals(listOf(emptyList<String>()), run(listOf(snap("danger", 50, listOf(watchedQueue(0, "danger"))))).kinds)
    }

    @Test @DisplayName("level must hold two polls; danger and recovery notify once") fun `level must hold two polls - danger and recovery notify once`() {
        val r = run(listOf(snap("ok"), snap("danger"), snap("ok"), snap("danger"), snap("danger"), snap("danger"), snap("warning"), snap("ok"), snap("ok")))
        assertEquals(listOf(listOf(), listOf(), listOf(), listOf(), listOf("danger"), listOf(), listOf(), listOf(), listOf("recovered")), r.kinds)
        assertEquals(listOf("Queue Visualizer: critical queue depth", "Queue Visualizer: queues recovered"), r.titles)
        // Recovery without a preceding danger is silent; warning alone never notifies.
        assertEquals(emptyList<String>(), run(listOf(snap("ok"), snap("warning"), snap("warning"), snap("ok"), snap("ok"))).kinds.flatten())
        // An unreachable broker is a danger too.
        val down = errorSnapshot(base, base.url, "connect ECONNREFUSED", 0)
        assertEquals(listOf("RabbitMQ is down"), run(listOf(snap("ok"), down, down)).titles)
    }

    @Test fun `at most one notification per kind per 5 minutes`() {
        val flap = listOf(snap("ok"), snap("danger"), snap("danger"), snap("ok"), snap("ok"), snap("danger"), snap("danger"))
        val r = run(flap)
        assertEquals(listOf("danger", "recovered"), r.kinds.flatten())
        val later = run(listOf(snap("ok"), snap("ok"), snap("danger"), snap("danger")), all, r.state, 1_000_000 + 30_000 + THROTTLE_MS)
        // The flap ended in danger, so the first confirmed ok is a recovery, then the next danger is allowed again.
        assertEquals(listOf("recovered", "danger"), later.kinds.flatten())
    }

    @Test fun `dead letters notify after two rising polls and report the rise once throttling ends`() {
        val r = run(listOf(snap("ok", 0), snap("ok", 5), snap("ok", 5), snap("ok", 5), snap("ok", 9), snap("ok", 12)))
        assertEquals(listOf(listOf(), listOf(), listOf("dlq"), listOf(), listOf(), listOf()), r.kinds)
        // A drop (purge) lowers the baseline; a single blip that disappears never notifies.
        assertEquals(emptyList<String>(), run(listOf(snap("ok", 10), snap("ok", 2), snap("ok", 3), snap("ok", 2))).kinds.flatten())
        // Throttled rises are kept and reported after the window.
        val after = run(listOf(snap("ok", 12), snap("ok", 12)), all, r.state, 1_000_000 + THROTTLE_MS + 10_000)
        assertEquals(listOf("dlq"), after.kinds.flatten())
    }

    @Test fun `watched queue losing consumers or crossing its threshold notifies`() {
        val r = run(listOf(snap("ok", 0, listOf(watchedQueue(2))), snap("ok", 0, listOf(watchedQueue(0))), snap("ok", 0, listOf(watchedQueue(0))), snap("ok", 0, listOf(watchedQueue(0, "warning"))), snap("ok", 0, listOf(watchedQueue(0, "warning")))))
        assertEquals(listOf(listOf(), listOf(), listOf("consumers"), listOf(), listOf("threshold")), r.kinds)
        assertEquals(listOf("Queue Visualizer: orders has no consumers", "Queue Visualizer: orders warning"), r.titles)
        // A queue added mid-run starts a baseline instead of notifying.
        assertEquals(emptyList<String>(), run(listOf(snap("ok"), snap("ok", 0, listOf(watchedQueue(0, "danger"))), snap("ok", 0, listOf(watchedQueue(0, "danger"))))).kinds.flatten())
    }

    @Test fun `turned-off kinds stay silent but keep tracking`() {
        val off = NotifyPrefs(notifyLevel = false, notifyDlq = false, notifyWatch = false)
        val r = run(listOf(snap("ok", 0, listOf(watchedQueue(1))), snap("danger", 4, listOf(watchedQueue(0, "danger"))), snap("danger", 8, listOf(watchedQueue(0, "danger")))), off)
        assertEquals(emptyList<String>(), r.kinds.flatten())
        assertEquals("danger", r.state.level?.confirmed)
        assertEquals(8L, r.state.dlq?.baseline)
    }
}
