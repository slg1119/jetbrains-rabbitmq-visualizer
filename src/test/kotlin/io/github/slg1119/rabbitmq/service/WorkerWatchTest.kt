package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.core.*
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** Port of ui/src/worker-watch.test.ts. */
class WorkerWatchTest {
    private val bulk = (0 until 320).joinToString(",") { """{"name":"bulk-$it","vhost":"/","messages":${1000 + it},"messages_ready":${1000 + it},"consumers":1}""" }

    @Test fun `watched queue thresholds drive status bar text and tone, even outside the top 300`() = runTest {
        var orders = 5
        val stub = StubBroker.polling { """[$bulk,{"name":"orders","vhost":"/","messages":$orders,"messages_ready":$orders,"consumers":1}]""" }
        val host = WorkspaceHost()
        host.storage.set("watchlist", Json.parseToJsonElement("""[{"vhost":"/","name":"orders","warnAt":10,"dangerAt":50}]"""))
        host.settings.set("warnAt", JsonPrimitive(0)); host.settings.set("dangerAt", JsonPrimitive(0))
        val worker = Worker(host, stub, backgroundScope)
        try {
            var s = worker.snapshot()
            assertFalse(s.queues.any { it.name == "orders" })
            assertEquals(5L, s.watched[0].row?.messages)
            var update = host.inner.statuses.last()
            assertEquals("orders 5", update.text)
            assertEquals("success", update.tone)
            assertTrue(Regex("^Watched:\n  orders  R 5 · U 0 · C 1").containsMatchIn(update.tooltip))
            orders = 60
            s = worker.snapshot()
            assertEquals("danger", s.level)
            update = host.inner.statuses.last()
            assertEquals("orders 60", update.text)
            assertEquals("danger", update.tone)
            assertTrue(Regex("orders: Messages 60 ≥ 50").containsMatchIn(s.reasons.joinToString("\n")))
            // History is persisted for the next start.
            val stored = host.storage.get("history")!!.jsonObject
            assertEquals(JsonPrimitive(1), stored["v"])
            assertTrue(stored["total"]!!.jsonArray.size >= 1)
            assertNotNull(s.trends)
        } finally { worker.deactivate() }
    }

    @Test @DisplayName("notifications are debounced: two polls to confirm, one per kind and queue") fun `notifications are debounced - two polls to confirm, one per kind and queue`() = runTest {
        var consumers = 2
        val stub = StubBroker.polling { """[{"name":"orders","vhost":"/","messages":7,"messages_ready":7,"consumers":$consumers}]""" }
        val host = WorkspaceHost()
        host.storage.set("watchlist", Json.parseToJsonElement("""[{"vhost":"/","name":"orders"}]"""))
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            consumers = 0
            worker.request("rmq.refresh")
            assertEquals(0, host.inner.notifications.size)
            worker.request("rmq.refresh")
            assertEquals(listOf("Queue Visualizer: orders has no consumers" to "7 ready · vhost /"), host.inner.notifications)
            worker.request("rmq.refresh")
            consumers = 1
            worker.request("rmq.refresh")
            worker.request("rmq.refresh")
            consumers = 0
            worker.request("rmq.refresh")
            worker.request("rmq.refresh")
            assertEquals(1, host.inner.notifications.size)
        } finally { worker.deactivate() }
    }

    @Test fun `notifyWatch off keeps watched-queue notifications quiet`() = runTest {
        var consumers = 2
        val stub = StubBroker.polling { """[{"name":"orders","vhost":"/","messages":7,"consumers":$consumers}]""" }
        val host = WorkspaceHost()
        host.storage.set("watchlist", Json.parseToJsonElement("""[{"vhost":"/","name":"orders"}]"""))
        host.settings.set("notifyWatch", JsonPrimitive(false))
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            consumers = 0
            worker.request("rmq.refresh")
            worker.request("rmq.refresh")
            assertEquals(0, host.inner.notifications.size)
        } finally { worker.deactivate() }
    }

    @Test @DisplayName("rmq.watchlist reads and replaces the stored list, and the next poll uses it") fun `rmq watchlist reads and replaces the stored list, and the next poll uses it`() = runTest {
        val stub = StubBroker.polling { """[{"name":"orders","vhost":"/","messages":4,"consumers":1}]""" }
        val host = WorkspaceHost()
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh") // the poll started at activation
            assertEquals(obj("""{"entries":[]}"""), worker.request("rmq.watchlist", null))
            val answer = worker.request("rmq.watchlist", obj("""{"entries":[{"vhost":"/","name":"orders","warnAt":3},{"vhost":"/","name":"orders"}]}"""))
            assertEquals(obj("""{"entries":[{"vhost":"/","name":"orders","warnAt":3}]}"""), answer)
            assertEquals(Json.parseToJsonElement("""[{"vhost":"/","name":"orders","warnAt":3}]"""), host.storage.get("watchlist"))
            val s = worker.snapshot()
            assertEquals("warning", s.watched[0].level)
            worker.request("rmq.watchlist", obj("""{"entries":[]}"""))
            assertEquals(0, worker.snapshot().watched.size)
        } finally { worker.deactivate() }
    }
}
