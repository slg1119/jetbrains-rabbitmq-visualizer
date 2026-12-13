package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.bridge.BridgeRouter
import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.ide.BrokerKind
import io.github.slg1119.rabbitmq.ide.BrokerTarget
import io.github.slg1119.rabbitmq.ide.declareMissing
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class BrokerNamesTest {
    private val host = TestHost().apply { settings.set("url", JsonPrimitive("http://example.test")) }
    private val queue = BrokerTarget(BrokerKind.QUEUE, "/", "orders.created")
    private val exchange = BrokerTarget(BrokerKind.EXCHANGE, "/", "payments")
    private val profile = SnapshotProfile("dev", "Dev", "saved", "http://example.test", "test", "/", false, false)

    @Test fun coverage() {
        val names = BrokerNames.from(profile, Config(vhost = "/", queueFilter = "^orders\\."),
            listOf(RawQueue("orders.known", "/"), RawQueue("orders.other", "other")),
            setOf(ExchangeName("/", "known", "topic"), ExchangeName("other", "other", "direct")))
        assertFalse(names.missingQueue("orders.known"))
        assertTrue(names.missingQueue("ORDERS.created"))
        assertTrue(names.missingQueue("orders.other"))
        assertFalse(names.missingQueue("payments.capture"))
        assertFalse(names.copy(queueFilter = "[").missingQueue("orders.created"))
        assertFalse(names.missingExchange("known"))
        assertTrue(names.missingExchange("other"))
        assertFalse(names.copy(exchanges = null).missingExchange("other"))
        assertFalse(names.copy(queues = null).missingQueue("orders.created"))
    }

    @Test fun unfilteredNamesBeyondPanelLimitAndOneExchangeLookup() = runTest {
        val rows = (0..MAX_QUEUES).joinToString(",", "[", "]") {
            """{"name":"orders.$it","vhost":"other","messages":${MAX_QUEUES - it}}"""
        }
        val stub = StubBroker { r ->
            StubBroker.json(when {
                "/api/queues" in r.url -> rows
                "/api/exchanges" in r.url -> """[{"name":"payments","vhost":"other","type":"topic"}]"""
                "/api/overview" in r.url -> "{}"
                else -> "[]"
            })
        }
        val service = RabbitService(host, stub, backgroundScope)
        assertNull(service.brokerNames)
        assertEquals(MAX_QUEUES, service.poll().queues.size)
        val names = service.brokerNames!!
        assertFalse(names.missingQueue("orders.$MAX_QUEUES"))
        assertFalse(names.missingExchange("payments"))
        assertTrue(names.missingQueue("orders.created"))
        assertTrue(names.missingExchange("orders"))
        assertEquals(1, stub.calls.count { "/api/exchanges" in it.url })
    }

    @Test fun failedOrStalePollCannotReportMissing() = runTest {
        val stub = StubBroker { r ->
            if ("/api/exchanges" in r.url) StubBroker.json("{}", 403)
            else StubBroker.json(if ("/api/overview" in r.url) "{}" else "[]")
        }
        val poller = Poller(RabbitService(host, stub, backgroundScope))
        val result = poller.poll()
        assertTrue(poller.brokerNames()!!.missingQueue("orders"))
        assertFalse(poller.brokerNames()!!.missingExchange("orders"))
        assertNull(poller.brokerNames(result.fetchedAt + 60_000))
        stub.answer = { StubBroker.json("", 401) }
        poller.poll()
        assertNull(poller.brokerNames())
    }

    @Test fun sqsHasNoCacheOrFix() = runTest {
        val stub = StubBroker.polling { "[]" }
        val service = RabbitService(host, stub, backgroundScope)
        service.providerFactory = { pc ->
            object : BrokerProvider by RabbitProvider(service.client, pc.config, pc.password) {
                override val kind = SQS
                override val capabilities = SQS_CAPABILITIES
                override suspend fun fetchRaw() = RawData(RawOverview(), emptyList(), emptyList())
            }
        }
        val snapshot = service.poll()
        assertNull(service.brokerNames)
        val error = runCatching { declareMissing(service, snapshot.profile!!, queue, "classic", true) }.exceptionOrNull()
        assertEquals("not_permitted", (error as RpcError).code)
        val router = BridgeRouter(service, saveRmq = { error("SQS must not save RabbitMQ publish requests") })
        val response = router.dispatch("ide.saveRmq", obj("{}"))
        assertEquals(JsonPrimitive("not_permitted"), response.getValue("error").jsonObject["code"])
        assertTrue(stub.calls.isEmpty())
    }

    @Test fun changingCoverageInvalidatesPreviousPollImmediately() = runTest {
        val worker = Worker(WorkspaceHost(host), StubBroker.polling { "[]" }, backgroundScope)
        try {
            worker.service.poll()
            assertTrue(worker.service.brokerNames!!.missingQueue("orders.created"))
            host.settings.set("queueFilter", JsonPrimitive("^payments"))
            assertNull(worker.service.brokerNames)
            worker.service.poll()
            assertFalse(worker.service.brokerNames!!.missingQueue("orders.created"))
            host.settings.set("vhost", JsonPrimitive("shop"))
            assertNull(worker.service.brokerNames)
            worker.service.poll()
            assertEquals("shop", worker.service.brokerNames!!.vhost)
        } finally {
            worker.deactivate()
        }
    }

    @Test fun rejectsChangedOrReadOnlyConnection() = runTest {
        val stub = StubBroker.polling { "[]" }
        val service = RabbitService(host, stub, backgroundScope)
        val original = service.poll().profile!!
        host.settings.set("url", JsonPrimitive("http://other.test"))
        for (expected in listOf(original, service.poll().profile!!)) {
            if (expected != original) host.settings.set("readOnly", JsonPrimitive(true))
            val error = runCatching { declareMissing(service, expected, exchange, "topic", true) }.exceptionOrNull()
            assertEquals("not_permitted", (error as RpcError).code)
        }
        assertTrue(stub.calls.none { it.method == "PUT" })
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test fun confirmedDeclarationsUsePanelWritesAndRefresh() = runTest {
        val writes = mutableListOf<HttpRequestSpec>()
        val stub = StubBroker { r ->
            if (r.method == "PUT") writes.add(r)
            StubBroker.json(when {
                r.method == "PUT" -> ""
                "/api/overview" in r.url -> "{}"
                "/api/queues" in r.url && writes.isNotEmpty() -> """[{"name":"orders.created","vhost":"/"}]"""
                "/api/exchanges" in r.url && writes.size == 2 -> """[{"name":"payments","vhost":"/","type":"topic"}]"""
                else -> "[]"
            })
        }
        val worker = Worker(WorkspaceHost(host), stub, backgroundScope)
        try {
            val service = worker.service
            val expected = service.poll().profile!!
            assertTrue(service.brokerNames!!.missingQueue(queue.name))
            declareMissing(service, expected, queue, "quorum", true)
            runCurrent()
            assertTrue(writes.single().url.endsWith("/api/queues/%2F/orders.created"))
            assertEquals(obj("""{"durable":true,"auto_delete":false,"arguments":{"x-queue-type":"quorum"}}"""), obj(writes.single().body!!))
            assertFalse(service.brokerNames!!.missingQueue(queue.name))
            assertTrue(service.brokerNames!!.missingExchange(exchange.name))
            declareMissing(service, expected, exchange, "topic", false)
            runCurrent()
            assertTrue(writes.last().url.endsWith("/api/exchanges/%2F/payments"))
            assertEquals(obj("""{"type":"topic","durable":false,"auto_delete":false,"internal":false,"arguments":{}}"""), obj(writes.last().body!!))
            assertFalse(service.brokerNames!!.missingExchange(exchange.name))
        } finally {
            worker.deactivate()
        }
    }
}
