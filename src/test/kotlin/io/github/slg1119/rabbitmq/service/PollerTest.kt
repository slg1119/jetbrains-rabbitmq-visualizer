package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/** The worker.test.ts cases on polling and the status bar, plus Poller behaviour the TS tests cover only implicitly. */
@OptIn(ExperimentalCoroutinesApi::class)
class PollerTest {
    @Test fun `poll advertises provider metadata and reuses it until the settings change`() = runTest {
        val host = WorkspaceHost()
        val stub = StubBroker.polling { "[]" }
        val worker = Worker(host, stub, backgroundScope)
        var builds = 0
        var fetches = 0
        worker.service.providerFactory = { profile ->
            builds++
            val rabbit = RabbitProvider(worker.service.client, profile.config, profile.password)
            object : BrokerProvider by rabbit {
                override val kind = SQS
                override val capabilities = SQS_CAPABILITIES
                override suspend fun fetchRaw(): RawData {
                    fetches++
                    return RawData(RawOverview(), listOf(RawQueue(name = "orders")), emptyList())
                }
            }
        }
        try {
            val first = worker.snapshot()
            assertEquals(SQS, first.broker)
            assertEquals(SQS_CAPABILITIES, first.capabilities)
            assertEquals("orders", first.queues.single().name)
            worker.snapshot()
            assertEquals(1, builds)
            assertEquals(2, fetches)
            assertTrue(stub.calls.isEmpty())
            host.secrets.set("password", "fictional-updated-password")
            worker.snapshot()
            assertEquals(2, builds)
        } finally { worker.deactivate() }
    }

    @Test fun `refresh posts metrics and skips identical status updates`() = runTest {
        val stub = StubBroker.polling { """[{"name":"jobs","messages":20,"messages_ready":20}]""" }
        val host = WorkspaceHost()
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            assertEquals(1, host.inner.statuses.size)
            assertEquals("20 msgs", host.inner.statuses[0].text)
            assertEquals("success", host.inner.statuses[0].tone)
            assertEquals("rmq.updated", host.inner.emits[0].first)
            worker.request("rmq.refresh")
            assertEquals(1, host.inner.statuses.size)
        } finally { worker.deactivate() }
    }

    @Test fun `401 produces danger status`() = runTest {
        val host = WorkspaceHost()
        val worker = Worker(host, StubBroker { StubBroker.json("", 401) }, backgroundScope)
        try {
            assertEquals("error", worker.snapshot().status)
            assertEquals("RabbitMQ down", host.inner.statuses[0].text)
            assertEquals("danger", host.inner.statuses[0].tone)
        } finally { worker.deactivate() }
    }

    @Test fun `a watchlist storage change polls after 400 ms`() = runTest {
        val stub = StubBroker.polling { """[{"name":"orders","vhost":"/","messages":4,"consumers":1}]""" }
        val host = WorkspaceHost()
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            val before = host.inner.emits.size
            host.storage.set("watchlist", Json.parseToJsonElement("""[{"vhost":"/","name":"orders"}]"""))
            advanceTimeBy(399); runCurrent()
            assertEquals(before, host.inner.emits.size)
            advanceTimeBy(2); runCurrent()
            assertEquals(before + 1, host.inner.emits.size)
            assertEquals(listOf("orders"), worker.service.snapshot.watched.map { it.name })
            // The poller's own history writes do not poll.
            host.storage.set("history", JsonObject(emptyMap()))
            advanceTimeBy(1000); runCurrent()
            assertEquals(before + 1, host.inner.emits.size)
        } finally { worker.deactivate() }
    }

    @Test fun `switching profile stops live taps and resets the snapshot history`() = runTest {
        val stub = StubBroker.polling { """[{"name":"jobs","vhost":"/","messages":3}]""" }
        val host = WorkspaceHost()
        host.storage.set(PROFILES_KEY, Json.parseToJsonElement("""[{"id":"b","name":"B","url":"http://b:15672","username":"guest","vhost":"","readOnly":false}]"""))
        val worker = Worker(host, stub, backgroundScope)
        var stops = 0
        worker.service.taps = object : TapEngine { override suspend fun stopAll() { stops++ } }
        try {
            worker.request("rmq.refresh"); worker.request("rmq.refresh")
            assertEquals(2, worker.service.snapshot.history.size)
            worker.request("rmq.profiles.activate", obj("""{"id":"b"}"""))
            runCurrent()
            assertEquals(1, stops)
            assertEquals(1, worker.service.snapshot.history.size)
            assertEquals("http://b:15672", worker.service.snapshot.url)
        } finally { worker.deactivate() }
    }

    @Test fun `stop saves history not yet saved`() = runTest {
        val stub = StubBroker.polling { "[]" }
        val host = WorkspaceHost()
        val worker = Worker(host, stub, backgroundScope)
        worker.request("rmq.refresh")
        host.storage.delete("history")
        Thread.sleep(3) // the second point must be newer than the first save (same millisecond = "already saved")
        worker.request("rmq.refresh") // within 60 s of the first save: not saved
        assertNull(host.storage.get("history"))
        worker.deactivate(); runCurrent()
        // Both polls fall in one 5 s bucket of TOTAL_SCHEME, so the saved store holds the later point.
        assertEquals(1, decodeStore(host.storage.get("history"), System.currentTimeMillis()).total.size)
    }

    @Test fun `env files over 256 KiB are skipped unread`(@TempDir tmp: Path) = runTest {
        val dir = Files.createDirectories(tmp.resolve("big"))
        Files.writeString(dir.resolve(".env"), "RABBITMQ_URL=amqp://u:p@huge-host/\n" + "#".repeat(MAX_ENV_BYTES))
        Files.writeString(dir.resolve(".env.development"), "RABBITMQ_HOST=dev-host\n")
        val host = WorkspaceHost()
        val worker = Worker(host, StubBroker.polling { "[]" }, backgroundScope)
        try {
            host.focus(dir); worker.profiles.ready()
            val snap = worker.snapshot()
            assertEquals("http://dev-host:15672", snap.profile?.detected?.url)
            assertEquals(listOf(".env.development"), snap.profile?.detected?.files)
            assertTrue(host.inner.logs.any { it.startsWith("Skipped .env in ") && it.endsWith(": over 256 KiB") })
        } finally { worker.deactivate() }
    }
}
