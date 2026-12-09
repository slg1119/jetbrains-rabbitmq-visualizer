package io.github.slg1119.rabbitmq.mcp

import io.github.slg1119.rabbitmq.broker.*
import io.github.slg1119.rabbitmq.client.DeleteQueueOptions
import io.github.slg1119.rabbitmq.client.PublishResult
import io.github.slg1119.rabbitmq.core.DEFAULT_CONFIG
import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.service.*
import io.github.slg1119.rabbitmq.sqs.*
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

private const val FAKE_SECRET = "fictional-profile-secret"
private const val SQS_QUEUE = "orders.fifo"

class QueueToolsTest {
    @Test fun queueToolsOnRabbitMq() = runTest {
        val row = """{"name":"orders","vhost":"/","messages":2,"messages_ready":2,"consumers":0,"message_stats":{"publish_details":{"rate":1.234}}}"""
        val broker = StubBroker { request ->
            val url = request.url
            StubBroker.json(when {
                url.endsWith("/publish") -> {
                    val body = Json.parseToJsonElement(request.body!!).jsonObject
                    assertEquals(JsonPrimitive("orders"), body["routing_key"])
                    assertEquals(JsonPrimitive("application/json"), body["properties"]!!.jsonObject["content_type"])
                    """{"routed":true}"""
                }
                url.endsWith("/get") || url.endsWith("/bindings") || "/api/nodes" in url -> "[]"
                "/api/overview" in url -> "{}"
                "/api/queues?" in url -> "[$row]"
                else -> row
            })
        }
        val tools = createTools(RabbitService(writableHost(), broker, backgroundScope)).associateBy { it.name }
        val overview = tools.call("queue_overview")
        assertEquals(JsonPrimitive("rabbitmq"), overview["broker"])
        assertEquals(JsonPrimitive(true), overview["capabilities"]!!.jsonObject["cluster"])
        assertJson("""{"vhost":"(all)","matched":1,"returned":1,"truncated":false,"queues":[{"name":"orders","vhost":"/","messages":2,"ready":2,"unacked":0,"consumers":0,"state":"unknown","publishRate":1.23,"deliverRate":null,"isDlq":false}]}""",
            tools.call("queue_list", """{"filter":"^ORDER","limit":1,"nonEmptyOnly":true}"""))
        val detail = tools.call("queue_get", """{"queue":"orders"}""")
        assertEquals(JsonPrimitive("orders"), detail["name"])
        assertJson("{}", detail["sourceTypes"])
        assertJson("""{"vhost":"/","queue":"orders","returned":0,"queueDepth":0,"messages":[]}""",
            tools.call("queue_peek", """{"queue":"orders","count":1}"""))
        assertJson("""{"routed":true,"vhost":"/","exchange":"(default)","routing_key":"orders"}""",
            tools.call("queue_publish", """{"queue":"orders","payload":"","contentType":"application/json"}"""))
        assertJson("""{"vhost":"/","from":"orders.dlq","to":"orders","method":"republish","moved":0,"failed":0,"returned":0}""",
            tools.call("queue_redrive", """{"from":"orders.dlq","to":"orders","count":1}"""))
    }

    @Test fun queueToolsOnSqs() = runTest {
        val sqs = FakeSqs()
        val tools = sqsTools(sqs)
        val overview = tools.call("queue_overview")
        assertEquals(JsonPrimitive("sqs"), overview["broker"])
        assertEquals(JsonPrimitive("https://sqs.example:9324"), overview["url"])
        assertEquals(JsonPrimitive(true), overview["capabilities"]!!.jsonObject["moveTasks"])
        assertJson("[]", overview["stalled"]!!.jsonObject["top"])
        assertJson("""{"vhost":"(all)","matched":1,"returned":1,"truncated":false,"queues":[{"vhost":"us-east-1","name":"orders.fifo","messages":0,"ready":0,"unacked":0,"consumers":null,"state":"unknown","publishRate":null,"deliverRate":null,"isDlq":true,"fifo":true,"delayed":2}]}""",
            tools.call("queue_list", """{"filter":"ORDERS","nonEmptyOnly":true}"""))
        val detail = tools.call("queue_get", """{"vhost":"us-east-1","queue":"orders.fifo"}""")
        assertEquals(JsonPrimitive(SQS_QUEUE), detail["queue"])
        assertEquals(JsonPrimitive("us-east-1"), detail["vhost"])
        assertEquals(JsonPrimitive(true), detail["sqs"]!!.jsonObject["fifo"])
        val peek = tools.call("queue_peek", """{"vhost":"us-east-1","queue":"orders.fifo","count":1}""")
        assertEquals(JsonPrimitive(4), peek["queueDepth"])
        val message = peek["messages"]!!.jsonArray.single().jsonObject
        assertEquals(JsonPrimitive("é".repeat(2048)), message["payload"])
        assertEquals(JsonPrimitive(true), message["truncated"])
        tools.call("queue_publish", """{"vhost":"us-east-1","queue":"orders.fifo","payload":"test","contentType":"text/plain","headers":{"sample":true},"sqs":{"messageGroupId":"batch","deduplicationId":"test","delaySeconds":0}}""")
        val sent = sqs.published.single()
        assertEquals(SqsPublishOptions("batch", "test", 0), sent.sqs)
        assertEquals("text/plain", sent.input.contentType)
        assertEquals(JsonPrimitive(true), sent.input.headers?.get("sample"))
        val failure = runCatching { tools.call("queue_redrive", """{"from":"orders.fifo","count":17}""") }.exceptionOrNull()
        assertEquals("""SQS move tasks always move every message in the queue; pass count "all" (optionally with maxPerSecond).""", failure?.message)
        assertTrue(sqs.moves.isEmpty())
        assertJson("""{"method":"move-task","taskHandle":"task-1"}""",
            tools.call("queue_redrive", """{"from":"orders.fifo","to":" ","maxPerSecond":17}"""))
        assertEquals(listOf(Triple(SQS_QUEUE, null, 17)), sqs.moves)
    }

    @Test fun rabbitRedriveKeepsItsConnectionWhenTheActiveProfileChanges() = runTest {
        val sqs = FakeSqs()
        val transport = StubBroker { request -> StubBroker.json(if (request.url.endsWith("/get")) "[]" else "{}") }
        val service = RabbitService(writableHost(), transport, backgroundScope)
        val rabbit = RabbitProvider(service.client, DEFAULT_CONFIG, "fictional-password")
        var loads = 0
        service.connections = object : ConnectionSource {
            override suspend fun connection() = Connection(
                DEFAULT_CONFIG, "fictional-password", false, if (loads++ == 0) rabbit else sqs
            )
        }
        val tools = createTools(service).associateBy { it.name }
        val result = tools.call("queue_redrive", """{"from":"q.dlq","to":"q","count":1}""")
        assertEquals(JsonPrimitive("republish"), result["method"])
        assertEquals(1, loads)
        assertTrue(sqs.moves.isEmpty())
    }

    @Test fun guardedPeekRejectsForceAndWriteGuardsRunBeforeBrokerCalls() = runTest {
        val sqs = FakeSqs(PeekGuard(true, 3, "orders-dead"))
        val peek = runCatching { sqsTools(sqs).call("queue_peek", """{"queue":"orders","force":true}""") }.exceptionOrNull()
        assertEquals("not_permitted", (peek as RpcError).code)
        assertEquals("Peeking orders could move messages to orders-dead (maxReceiveCount 3); peek it from the panel if you mean it.", peek.message)
        assertEquals(0, sqs.peeks)
        val broker = StubBroker { error("unexpected RabbitMQ request") }
        for (readOnly in listOf(true, false)) {
            val host = TestHost().apply {
                settings.set("mcpAllowWrites", JsonPrimitive(readOnly))
                settings.set("readOnly", JsonPrimitive(readOnly))
            }
            val rabbitTools = createTools(RabbitService(host, broker, backgroundScope)).associateBy { it.name }
            for (tools in listOf(rabbitTools, sqsTools(sqs, host, readOnly))) {
                for ((name, args) in mapOf("queue_publish" to """{"queue":"q","payload":""}""", "queue_redrive" to """{"from":"q"}""")) {
                    val failure = runCatching { tools.call(name, args) }.exceptionOrNull() as RpcError
                    assertEquals("not_permitted", failure.code)
                    assertTrue(failure.message.orEmpty().contains(if (readOnly) "readOnly setting is on" else "mcpAllowWrites) is off"))
                }
            }
        }
        assertTrue(broker.calls.isEmpty())
        assertTrue(sqs.moves.isEmpty())
        assertTrue(sqs.published.isEmpty())
    }

    @Test fun everySqsToolAndAliasKeepsCredentialsOutOfMcpAnswers() = runTest {
        val tools = sqsTools(FakeSqs())
        val router = McpRouter(1234, tools.values.toList())
        suspend fun call(method: String, params: JsonObject): JsonObject {
            val body = buildJsonObject { put("jsonrpc", "2.0"); put("id", 1); put("method", method); put("params", params) }
            val response = router.route(McpRequest("POST", "/mcp", mapOf("host" to "localhost:1234"), body.toString()))
            assertFalse(response.body.contains(FAKE_SECRET))
            return Json.parseToJsonElement(response.body).jsonObject.getValue("result").jsonObject
        }
        val listed = call("tools/list", buildJsonObject {}).getValue("tools").jsonArray
        assertEquals(tools.keys.toList(), listed.map { it.jsonObject.getValue("name").jsonPrimitive.content })
        assertEquals(15, listed.size)
        val redrive = listed.map { it.jsonObject }.single { it["name"] == JsonPrimitive("queue_redrive") }
        val properties = redrive.getValue("inputSchema").jsonObject.getValue("properties").jsonObject
        assertEquals(JsonPrimitive(500), properties.getValue("maxPerSecond").jsonObject["maximum"])
        assertEquals(JsonPrimitive("all"), properties.getValue("count").jsonObject["default"])
        val unsupported = setOf("rabbitmq_cluster", "rabbitmq_tap")
        val answers = tools.keys.associateWith { name ->
            val result = call("tools/call", buildJsonObject {
                put("name", name)
                putJsonObject("arguments") { put("name", SQS_QUEUE); put("queue", SQS_QUEUE); put("from", SQS_QUEUE); put("payload", "") }
            })
            assertEquals(JsonPrimitive(name in unsupported), result["isError"])
            if (name in unsupported) assertTrue(result.toString().contains("is not available for SQS profiles; use queue_* tools."))
            result
        }
        val aliases = mapOf(
            "overview" to "overview", "list_queues" to "list", "get_queue" to "get",
            "peek_messages" to "peek", "dlq_summary" to "peek", "publish" to "publish", "redrive_dlq" to "redrive"
        )
        for ((legacy, queue) in aliases) {
            if (queue == "overview") {
                fun overview(name: String): Map<String, JsonElement> {
                    val text = answers.getValue(name).getValue("content").jsonArray.single().jsonObject.getValue("text")
                    return Json.parseToJsonElement(text.jsonPrimitive.content).jsonObject - "fetchedAt"
                }
                assertEquals(overview("queue_overview"), overview("rabbitmq_overview"))
            } else {
                assertEquals(answers["queue_$queue"], answers["rabbitmq_$legacy"])
            }
        }
        for (name in unsupported) {
            val failure = runCatching { tools.call(name) }.exceptionOrNull() as RpcError
            assertEquals("not_permitted", failure.code)
        }
        val exchangeError = runCatching {
            tools.call("rabbitmq_publish", """{"exchange":"orders","routing_key":"orders.fifo","payload":""}""")
        }.exceptionOrNull() as RpcError
        assertEquals("not_permitted", exchangeError.code)
        assertEquals(JsonPrimitive(SQS_QUEUE), tools.call("rabbitmq_publish",
            """{"exchange":"amq.default","routing_key":"orders.fifo","payload":""}""")["routing_key"])
    }

    private suspend fun writableHost() = TestHost().apply { settings.set("mcpAllowWrites", JsonPrimitive(true)) }

    private suspend fun TestScope.sqsTools(sqs: FakeSqs, host: TestHost? = null, readOnly: Boolean = false): Map<String, McpTool> {
        val service = RabbitService(host ?: writableHost(), StubBroker { error("unexpected RabbitMQ request") }, backgroundScope)
        service.connections = object : ConnectionSource {
            override suspend fun connection() = Connection(
                DEFAULT_CONFIG.copy(url = "https://user:$FAKE_SECRET@sqs.example:9324/private?token=$FAKE_SECRET"),
                FAKE_SECRET, readOnly, sqs
            )
        }
        return createTools(service).associateBy { it.name }
    }

    private suspend fun Map<String, McpTool>.call(name: String, args: String = "{}") =
        getValue(name).run(Json.parseToJsonElement(args).jsonObject).jsonObject

    private fun assertJson(expected: String, actual: JsonElement?) = assertEquals(Json.parseToJsonElement(expected), actual)
}

private class FakeSqs(private val guard: PeekGuard = PeekGuard(false)) : SqsBroker {
    override val kind = SQS
    override val capabilities = SQS_CAPABILITIES
    private val info = SqsQueueInfo(
        "https://sqs.example/123456789012/$SQS_QUEUE", "arn:aws:sqs:us-east-1:123456789012:$SQS_QUEUE",
        true, 30, 3600, 0, sourceQueues = listOf("upstream")
    )
    var peeks = 0
    val published = mutableListOf<BrokerPublishInput>()
    val moves = mutableListOf<Triple<String, String?, Int?>>()
    override suspend fun fetchRaw() = RawData(RawOverview(), listOf(
        RawQueue(name = SQS_QUEUE, vhost = "us-east-1", messages_delayed = 2, sqs = info)
    ), emptyList())
    override suspend fun queueDetail(vhost: String, name: String) = buildJsonObject {
        put("queue", name)
        put("vhost", vhost)
        put("sqs", RmqJson.encodeToJsonElement(SqsQueueInfo.serializer(), info))
    }
    override suspend fun getMessages(vhost: String, queue: String, count: Int, requeue: Boolean, force: Boolean): JsonArray {
        assertTrue(requeue)
        assertFalse(force)
        peeks += 1
        return buildJsonArray {
            add(buildJsonObject {
                put("payload", "é".repeat(3000)); put("payload_encoding", "string")
                put("payload_bytes", 6000); put("message_count", 3)
            })
        }
    }
    override suspend fun publish(input: BrokerPublishInput): PublishResult {
        published += input
        return PublishResult(true)
    }
    override suspend fun peekGuard(queue: String) = guard
    override suspend fun redrive(from: String, to: String?, maxPerSecond: Int?): RedriveResult {
        moves += Triple(from, to, maxPerSecond)
        return RedriveResult(method = "move-task", taskHandle = "task-1")
    }
    override suspend fun purgeQueue(vhost: String, queue: String): Unit = error("unexpected purge")
    override suspend fun deleteQueue(vhost: String, queue: String, opts: DeleteQueueOptions): Unit = error("unexpected delete")
    override suspend fun declareQueue(vhost: String, name: String, opts: QueueOptions): Unit = error("unexpected declare")
    override suspend fun redriveTargets(queue: String): RedriveTargets = error("unexpected redrive targets")
    override suspend fun listMoveTasks(queue: String): List<MoveTask> = error("unexpected list move tasks")
    override suspend fun startMoveTask(input: MoveTaskStartRequest): String = error("unexpected start move task")
    override suspend fun cancelMoveTask(taskHandle: String): Long = error("unexpected cancel move task")
    override fun purgeCooldownMs(queue: String): Long = error("unexpected purge cooldown")
}
