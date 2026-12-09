package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.client.FakeTransport
import io.github.slg1119.rabbitmq.client.PublishResult
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.RedriveResult
import io.github.slg1119.rabbitmq.domain.RedriveTargets
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.sqs.*
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class SqsHandlersTest {
    private class FakeSqs(delegate: BrokerProvider) : SqsBroker, BrokerProvider by delegate {
        override val kind = SQS
        override val capabilities = SQS_CAPABILITIES
        val forceArgs = mutableListOf<Boolean>()
        val published = mutableListOf<BrokerPublishInput>()
        var redriveInput: Triple<String, String?, Int?>? = null
        var started: MoveTaskStartRequest? = null
        var cancelled: String? = null
        var purged: String? = null

        override suspend fun getMessages(vhost: String, queue: String, count: Int, requeue: Boolean, force: Boolean): JsonArray {
            forceArgs.add(force)
            return JsonArray(emptyList())
        }
        override suspend fun publish(input: BrokerPublishInput): PublishResult {
            published.add(input)
            return PublishResult(true)
        }
        override suspend fun purgeQueue(vhost: String, queue: String) {
            purged = queue
        }
        override fun purgeCooldownMs(queue: String): Long = if (queue == purged) 59_999L else 0L
        override suspend fun peekGuard(queue: String) = PeekGuard(true, 5, "orders-dlq")
        override suspend fun redriveTargets(queue: String) = RedriveTargets(listOf("orders"), "orders", "dead-letter-routing-key", false)
        override suspend fun redrive(from: String, to: String?, maxPerSecond: Int?): RedriveResult {
            redriveInput = Triple(from, to, maxPerSecond)
            return RedriveResult(method = "move-task", taskHandle = "task-handle")
        }
        override suspend fun listMoveTasks(queue: String) = listOf(MoveTask("task-handle", "RUNNING", queue, moved = 0L, startedAt = 123L))
        override suspend fun startMoveTask(input: MoveTaskStartRequest): String {
            started = input
            return "task-handle"
        }
        override suspend fun cancelMoveTask(taskHandle: String): Long {
            cancelled = taskHandle
            return 3L
        }
    }

    private class Fixture(scope: CoroutineScope, readOnly: Boolean) {
        val transport = FakeTransport(emptyMap())
        val host = TestHost().also { it.settings.set("readOnly", JsonPrimitive(readOnly)) }
        val service = RabbitService(host, transport, scope)
        val provider = FakeSqs(RabbitProvider(service.client, DEFAULT_CONFIG, "fictional"))
        init {
            service.providerFactory = { provider }
            MessageHandlers.register(service)
        }
        suspend fun request(method: String, input: String): JsonObject =
            service.registry.dispatch("rmq.$method", Json.parseToJsonElement(input)).jsonObject
        suspend fun error(method: String, input: String): RpcError =
            runCatching { request(method, input) }.exceptionOrNull() as RpcError
    }

    @Test fun `peek passes force while search uses an ordinary requeue peek`() = runTest {
        val f = Fixture(backgroundScope, false)
        f.request("peek", """{"vhost":"","queue":"orders","force":true}""")
        f.request("searchFetch", """{"vhost":"","queue":"orders"}""")
        assertEquals(listOf(true, false), f.provider.forceArgs)
        assertTrue(f.transport.requests.isEmpty())
    }

    @Test fun `read-only permits guard and task listing but refuses both task mutations`() = runTest {
        val f = Fixture(backgroundScope, true)
        assertEquals(JsonPrimitive(true), f.request("peekGuard", """{"vhost":"","queue":"orders"}""")["blocked"])
        val task = f.request("moveTasks", """{"queue":"orders-dlq"}""").getValue("tasks").jsonArray.single().jsonObject
        assertEquals(JsonPrimitive("RUNNING"), task["status"])
        assertEquals("not_permitted", f.error("moveTask.start", """{"source":"orders-dlq"}""").code)
        assertEquals("not_permitted", f.error("moveTask.cancel", """{"taskHandle":"task-handle"}""").code)
        assertNull(f.provider.started)
        assertNull(f.provider.cancelled)
    }

    @Test fun `task mutations return the panel response objects`() = runTest {
        val f = Fixture(backgroundScope, false)
        val started = f.request("moveTask.start", """{"source":"orders-dlq","destination":"","maxPerSecond":42}""")
        assertEquals(JsonPrimitive("task-handle"), started["taskHandle"])
        assertEquals(MoveTaskStartRequest("orders-dlq", null, 42), f.provider.started)
        assertEquals(JsonPrimitive(3L), f.request("moveTask.cancel", """{"taskHandle":"task-handle"}""")["moved"])
        assertEquals("task-handle", f.provider.cancelled)
    }

    @Test fun `redrive delegates with an empty destination and validates the optional rate`() = runTest {
        val f = Fixture(backgroundScope, false)
        val targets = f.request("redriveTargets", """{"vhost":"","queue":"orders-dlq"}""")
        assertEquals(JsonPrimitive("orders"), targets["suggested"])
        val response = f.request("redrive", """{"vhost":"","from":"orders-dlq","to":"","maxPerSecond":500.0}""")
        assertEquals(Triple("orders-dlq", null, 500), f.provider.redriveInput)
        assertEquals(JsonPrimitive("move-task"), response["method"])
        assertEquals(JsonPrimitive("task-handle"), response["taskHandle"])
        for (rate in listOf("0", "501", "1.5", "\"20\"", "null")) {
            val error = f.error("redrive", """{"vhost":"","from":"orders-dlq","maxPerSecond":$rate}""")
            assertEquals("maxPerSecond must be a whole number 1–500.", error.message)
        }
        assertEquals("Source and target are the same queue.",
            f.error("redrive", """{"vhost":"","from":"orders-dlq","to":"orders-dlq"}""").message)
        assertEquals(Triple("orders-dlq", null, 500), f.provider.redriveInput)
    }

    @Test fun `purge includes the SQS cooldown and moving messages is refused`() = runTest {
        val f = Fixture(backgroundScope, false)
        val response = f.request("purge", """{"vhost":"","queue":"orders"}""")
        assertEquals(JsonPrimitive(59_999L), response["cooldownMs"])
        val error = f.error("moveMessages", """{"vhost":"","source":"orders-dlq","destination":"orders"}""")
        assertEquals("invalid_params", error.code)
        assertEquals("Moving messages is not available for SQS profiles.", error.message)
        assertTrue(f.transport.requests.isEmpty())
    }

    @Test fun `publish passes SQS extras and replay uses the archived FIFO group and scalar headers`() = runTest {
        val f = Fixture(backgroundScope, false)
        f.request("publish", """{"vhost":"","routingKey":"payments.fifo","payload":"hello","sqs":{"messageGroupId":"group","deduplicationId":"first","delaySeconds":7}}""")
        f.request("replay", """{"vhost":"","exchange":"","routingKey":"payments.fifo","fileName":"orders.json","messages":[{"payload":"hello","payloadEncoding":"string","properties":{"sqs":{"messageGroupId":"archived"}},"headers":{"attempt":1,"nested":{"original":true}}}]}""")
        val (published, replayed) = f.provider.published
        assertEquals(SqsPublishOptions("group", "first", 7), published.sqs)
        assertEquals(SqsPublishOptions("archived", "orders.json-0"), replayed.sqs)
        assertEquals(setOf("attempt"), replayed.input.headers?.keys)
        assertTrue(replayed.rawProperties?.get("headers")?.jsonObject?.containsKey("nested") == true)
    }

    @Test fun `replay applies FIFO options through the broker interface and generates an ID per FIFO message`() = runTest {
        val f = Fixture(backgroundScope, false)
        f.service.providerFactory = { object : BrokerProvider by f.provider {} }
        f.request("replay", """{
            "vhost":"","exchange":"","routingKey":"payments.fifo","fileName":"batch.json",
            "sqs":{"messageGroupId":"new-group"},
            "messages":[
                {"payload":"one","payloadEncoding":"string","properties":{"sqs":{"messageGroupId":"archived-group"}}},
                {"payload":"two","payloadEncoding":"string"},
                {"payload":"three","payloadEncoding":"string","routingKey":"payments"}
            ]
        }""")
        assertEquals(
            listOf(SqsPublishOptions("new-group", "batch.json-0"), SqsPublishOptions("new-group", "batch.json-1"), SqsPublishOptions("new-group")),
            f.provider.published.map { it.sqs },
        )

        f.request("replay", """{
            "vhost":"","exchange":"","routingKey":"payments.fifo","fileName":"batch.json",
            "sqs":{"messageGroupId":"new-group","deduplicationId":"supplied"},
            "messages":[{"payload":"one","payloadEncoding":"string"}]
        }""")
        assertEquals(SqsPublishOptions("new-group", "supplied"), f.provider.published.last().sqs)
    }

}
