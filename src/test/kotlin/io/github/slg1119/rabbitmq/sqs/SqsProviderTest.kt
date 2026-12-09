package io.github.slg1119.rabbitmq.sqs

import io.github.slg1119.rabbitmq.aws.CredentialErrorCode
import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.broker.BrokerPublishInput
import io.github.slg1119.rabbitmq.broker.QueueOptions
import io.github.slg1119.rabbitmq.broker.SQS_CAPABILITIES
import io.github.slg1119.rabbitmq.client.DeleteQueueOptions
import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import io.github.slg1119.rabbitmq.client.HttpResponseSpec
import io.github.slg1119.rabbitmq.client.PublishInput
import io.github.slg1119.rabbitmq.client.PublishResult
import io.github.slg1119.rabbitmq.core.DEFAULT_CONFIG
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.domain.QueueCount
import io.github.slg1119.rabbitmq.domain.RedriveResult
import io.github.slg1119.rabbitmq.domain.RedriveTargets
import io.github.slg1119.rabbitmq.domain.summarize
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Instant

class SqsProviderTest {
    @Test
    fun `maps queue counts dead-letter links and delayed counts into the snapshot`() = runBlocking {
        val fixture = Fixture()
        val raw = fixture.provider.fetchRaw()
        assertEquals(listOf(jsonObject("""{"QueueNamePrefix":"order","MaxResults":1000}""")), fixture.bodies("ListQueues"))
        assertEquals(3, raw.queues.size)
        assertEquals(22L, raw.queues[0].messages)
        assertNull(raw.queues[0].consumers)
        assertEquals("orders-dlq", raw.queues[0].sqs?.deadLetterQueue)
        assertEquals(listOf("orders"), raw.queues[1].sqs?.sourceQueues)
        assertEquals(true, raw.queues[2].sqs?.fifo)
        val snapshot = summarize(raw, DEFAULT_CONFIG.copy(dlqPattern = ""), emptyList(), 0)
        assertEquals(true, snapshot.queues.find { it.name == "orders-dlq" }?.isDlq)
        assertEquals(QueueCount(), snapshot.stalled)
        assertEquals(5L, snapshot.queues.find { it.name == "orders" }?.delayed)
        assertEquals(TEST_REGION, snapshot.queues[0].vhost)
        assertEquals(SQS_CAPABILITIES, fixture.provider.capabilities)
    }

    @Test
    fun `follows ListQueues NextToken`() = runBlocking {
        val fixture = Fixture(mapOf("ListQueues" to { body ->
            if (body["NextToken"] == null) jsonObject("""{"QueueUrls":["${url("orders")}"],"NextToken":"page-2"}""")
            else jsonObject("""{"QueueUrls":["${url("orders-dlq")}"]}""")
        }))
        assertEquals(2, fixture.provider.fetchRaw().queues.size)
        assertEquals(listOf(null, JsonPrimitive("page-2")), fixture.bodies("ListQueues").map { it["NextToken"] })
    }

    @Test
    fun `guards a requeue peek and uses zero visibility after confirmation`() = runBlocking {
        val fixture = Fixture(mapOf("ReceiveMessage" to {
            jsonObject("""{"Messages":[{"MessageId":"message-1","Body":"주문",
                "Attributes":{"ApproximateReceiveCount":"2","SentTimestamp":"1000"},
                "MessageAttributes":{"tries":{"DataType":"Number","StringValue":"2"}}}]}""")
        }))
        val provider = fixture.provider
        assertEquals(PeekGuard(true, 3, "orders-dlq"), provider.peekGuard("orders"))
        invalid("Peeking orders counts as a receive: after 3 receives SQS moves messages to orders-dlq. Confirm to peek anyway.") {
            provider.getMessages(TEST_REGION, "orders", 1, requeue = true)
        }
        assertTrue(fixture.bodies("ReceiveMessage").isEmpty())
        val message = provider.getMessages(TEST_REGION, "orders", 1, requeue = true, force = true).single().jsonObject
        val receive = fixture.bodies("ReceiveMessage").single()
        assertEquals(JsonPrimitive(0), receive["VisibilityTimeout"])
        assertEquals(JsonArray(listOf(JsonPrimitive("All"))), receive["MessageSystemAttributeNames"])
        assertEquals(receive["MessageSystemAttributeNames"], receive["MessageAttributeNames"])
        assertEquals(jsonObject("""{"payload":"주문","payload_encoding":"string","payload_bytes":6,
            "redelivered":true,"exchange":"","routing_key":"orders","message_count":19,
            "properties":{"message_id":"message-1","headers":{"tries":2},
            "sqs":{"messageId":"message-1","receiveCount":2,"sentAt":1000}}}"""), message)
    }

    @Test
    fun `ack mode receives in batches of ten and deletes the received messages`() = runBlocking {
        val fixture = Fixture(mapOf(
            "ReceiveMessage" to { body ->
                buildJsonObject {
                    putJsonArray("Messages") {
                        repeat(body.getValue("MaxNumberOfMessages").jsonPrimitive.int) { index ->
                            addJsonObject {
                                put("MessageId", "message-$index")
                                put("ReceiptHandle", "receipt-$index")
                                put("Body", "example")
                            }
                        }
                    }
                }
            },
            "DeleteMessageBatch" to { jsonObject("{}") },
        ))
        assertEquals(11, fixture.provider.getMessages(TEST_REGION, "orders", 11, requeue = false).size)
        val receive = fixture.bodies("ReceiveMessage")
        assertEquals(listOf(JsonPrimitive(10), JsonPrimitive(1)), receive.map { it["MaxNumberOfMessages"] })
        assertEquals(JsonPrimitive(45), receive[0]["VisibilityTimeout"])
        val entries = fixture.bodies("DeleteMessageBatch")[0].getValue("Entries").jsonArray
        assertEquals(10, entries.size)
        assertEquals(JsonPrimitive("receipt-0"), entries[0].jsonObject["ReceiptHandle"])
    }

    @Test
    fun `FIFO publish requires a group and maps options base64 and message attributes`() = runBlocking {
        val fixture = Fixture(mapOf("SendMessage" to { jsonObject("{}") }))
        val input = PublishInput(TEST_REGION, routingKey = "payments.fifo", payload = "7KO866y4",
            payloadEncoding = "base64", headers = jsonObject("""{"trace":"example","attempts":2,"paid":true}"""))
        invalid("FIFO queues require a message group ID.") { fixture.provider.publish(BrokerPublishInput(input)) }
        invalid("The base64 payload must encode valid UTF-8.") {
            fixture.provider.publish(BrokerPublishInput(input.copy(payload = "/w=="), SqsPublishOptions("payments")))
        }
        assertEquals(PublishResult(true), fixture.provider.publish(BrokerPublishInput(input, SqsPublishOptions("payments", "payment-1"))))
        assertEquals(jsonObject("""{"QueueUrl":"${url("payments.fifo")}","MessageBody":"주문","MessageGroupId":"payments",
            "MessageDeduplicationId":"payment-1","MessageAttributes":{"trace":{"DataType":"String","StringValue":"example"},
            "attempts":{"DataType":"Number","StringValue":"2"},"paid":{"DataType":"String","StringValue":"true"}}}"""),
            fixture.bodies("SendMessage").single())
    }

    @Test
    fun `purge starts a per-queue 60-second cooldown`() = runBlocking {
        val fixture = Fixture(mapOf("PurgeQueue" to { jsonObject("{}") }))
        val provider = fixture.provider
        provider.purgeQueue(TEST_REGION, "orders")
        assertEquals(60_000L, provider.purgeCooldownMs("orders"))
        assertEquals(0L, provider.purgeCooldownMs("orders-dlq"))
        invalid("Purge is allowed once every 60 s; try again in 60 s.") { provider.purgeQueue(TEST_REGION, "orders") }
        assertEquals(1, fixture.bodies("PurgeQueue").size)
        fixture.advance(60_000)
        assertEquals(0L, provider.purgeCooldownMs("orders"))
        provider.purgeQueue(TEST_REGION, "orders")
        assertEquals(2, fixture.bodies("PurgeQueue").size)
    }

    @Test
    fun `declareQueue resolves the DLQ ARN and builds a RedrivePolicy`() = runBlocking {
        val fixture = Fixture(mapOf("CreateQueue" to { jsonObject("{}") }))
        fixture.provider.declareQueue(TEST_REGION, "orders", QueueOptions(arguments = jsonObject("""
            {"visibilityTimeout":45,"retentionSeconds":3600,"delaySeconds":5,"deadLetterQueue":"orders-dlq","maxReceiveCount":3}
        """)))
        assertEquals(jsonObject("""{"QueueUrl":"${url("orders-dlq")}","AttributeNames":["QueueArn"]}"""),
            fixture.bodies("GetQueueAttributes").single())
        val create = fixture.bodies("CreateQueue").single()
        assertEquals(JsonPrimitive("orders"), create["QueueName"])
        assertEquals(buildJsonObject {
            put("VisibilityTimeout", "45")
            put("MessageRetentionPeriod", "3600")
            put("DelaySeconds", "5")
            put("RedrivePolicy", """{"deadLetterTargetArn":"${arn("orders-dlq")}","maxReceiveCount":3}""")
        }, create["Attributes"])
    }

    @Test
    fun `redrive starts a move task and returns its handle`() = runBlocking {
        val fixture = Fixture(mapOf("StartMessageMoveTask" to { jsonObject("""{"TaskHandle":"task-1"}""") }))
        assertEquals(RedriveResult(method = "move-task", taskHandle = "task-1"), fixture.provider.redrive("orders-dlq", "orders", 25))
        assertEquals(jsonObject("""{"SourceArn":"${arn("orders-dlq")}","DestinationArn":"${arn("orders")}","MaxNumberOfMessagesPerSecond":25}"""),
            fixture.bodies("StartMessageMoveTask").single())
    }

    @Test
    fun `CloudWatch rates and age are cached for five minutes`() = runBlocking {
        val fixture = Fixture(mapOf("GetMetricData" to { body ->
            buildJsonObject {
                putJsonArray("MetricDataResults") {
                    val values = mapOf("NumberOfMessagesSent" to 600, "NumberOfMessagesDeleted" to 300,
                        "ApproximateAgeOfOldestMessage" to 90)
                    for (query in body.getValue("MetricDataQueries").jsonArray.map { it.jsonObject }) {
                        val stat = query.getValue("MetricStat").jsonObject
                        val metric = stat.getValue("Metric").jsonObject
                        val name = metric.getValue("MetricName").jsonPrimitive.content
                        addJsonObject {
                            put("Id", query.getValue("Id"))
                            putJsonArray("Values") { add(values.getValue(name)) }
                        }
                    }
                }
            }
        }), cloudwatchRates = true)
        val provider = fixture.provider
        val orders = provider.fetchRaw().queues.first()
        assertEquals(2.0, orders.message_stats?.publish_details?.rate)
        assertEquals(1.0, orders.message_stats?.deliver_get_details?.rate)
        assertEquals(90L, orders.sqs?.oldestAgeSeconds)
        assertTrue(provider.capabilities.cloudwatchRates)
        val initial = fixture.bodies("GetMetricData").size
        assertEquals(3, initial)
        fixture.advance(299_999)
        provider.fetchRaw()
        assertEquals(initial, fixture.bodies("GetMetricData").size)
        fixture.advance(1)
        provider.fetchRaw()
        assertEquals(initial * 2, fixture.bodies("GetMetricData").size)
    }

    @Test
    fun `estimates requests including each ListQueues page`() {
        assertEquals(290880L, estimateRequestsPerDay(100, 30))
        assertEquals(3009L, estimateRequestsPerDay(1001, 28_800))
    }

    @Test
    fun `queue detail uses the management shape and reports known source queues`() = runBlocking {
        val provider = Fixture().provider
        provider.fetchRaw()
        val detail = provider.queueDetail(TEST_REGION, "orders-dlq").jsonObject
        assertEquals(JsonPrimitive("Standard"), detail["type"])
        assertEquals(JsonPrimitive(true), detail["durable"])
        assertEquals(JsonPrimitive(22), detail["messages"])
        assertEquals(JsonArray(emptyList()), detail["bindings"])
        assertEquals(jsonObject("{}"), detail["sourceTypes"])
        assertEquals(JsonArray(listOf(JsonPrimitive("orders"))), detail.getValue("sqs").jsonObject["sourceQueues"])
        assertEquals(RedriveTargets(listOf("orders", "payments.fifo"), "orders", "dead-letter-routing-key", false),
            provider.redriveTargets("orders-dlq"))
    }

    @Test
    fun `guards delete and rejects invalid queue and publish arguments before mutation`() = runBlocking {
        val fixture = Fixture(mapOf("DeleteQueue" to { jsonObject("{}") }))
        val provider = fixture.provider
        invalid("Queue orders is not empty.") { provider.deleteQueue(TEST_REGION, "orders", DeleteQueueOptions(ifEmpty = true)) }
        assertTrue(fixture.bodies("DeleteQueue").isEmpty())
        provider.deleteQueue(TEST_REGION, "orders", DeleteQueueOptions(ifUnused = true))
        assertEquals(jsonObject("""{"QueueUrl":"${url("orders")}"}"""), fixture.bodies("DeleteQueue").single())
        invalid("Unsupported SQS queue argument: arbitrary.") {
            provider.declareQueue(TEST_REGION, "orders", QueueOptions(arguments = jsonObject("""{"arbitrary":1}""")))
        }
        invalid("visibilityTimeout must be a non-negative integer.") {
            provider.declareQueue(TEST_REGION, "orders", QueueOptions(arguments = jsonObject("""{"visibilityTimeout":0.5}""")))
        }
        invalid("FIFO queue names must end in .fifo and Standard queue names must not.") {
            provider.declareQueue(TEST_REGION, "orders", QueueOptions(arguments = jsonObject("""{"fifo":true}""")))
        }
        invalid("Give a dead-letter queue name and a positive integer maxReceiveCount.") {
            provider.declareQueue(TEST_REGION, "orders", QueueOptions(arguments = jsonObject("""{"maxReceiveCount":1}""")))
        }
        invalid("SQS does not support exchanges.") {
            provider.publish(BrokerPublishInput(PublishInput(TEST_REGION, "example", "orders", "example")))
        }
    }

    @Test
    fun `lists and cancels move tasks and can move back to source queues`() = runBlocking {
        val fixture = Fixture(mapOf(
            "ListMessageMoveTasks" to {
                jsonObject("""{"Results":[{"TaskHandle":"task-1","Status":"RUNNING","SourceArn":"${arn("orders-dlq")}",
                    "StartedTimestamp":100,"ApproximateNumberOfMessagesMoved":20},
                    {"Status":"FAILED","SourceArn":"${arn("orders-dlq")}","DestinationArn":"${arn("orders")}",
                    "StartedTimestamp":200,"MaxNumberOfMessagesPerSecond":25,"ApproximateNumberOfMessagesToMove":50,
                    "FailureReason":"Example reason"}]}""")
            },
            "CancelMessageMoveTask" to { jsonObject("""{"ApproximateNumberOfMessagesMoved":20}""") },
            "StartMessageMoveTask" to { jsonObject("""{"TaskHandle":"task-2"}""") },
        ))
        val provider = fixture.provider
        assertEquals(listOf(
            MoveTask(status = "FAILED", sourceQueue = "orders-dlq", destinationQueue = "orders", maxPerSecond = 25,
                moved = 0, toMove = 50, startedAt = 200, failureReason = "Example reason"),
            MoveTask(taskHandle = "task-1", status = "RUNNING", sourceQueue = "orders-dlq", moved = 20, startedAt = 100),
        ), provider.listMoveTasks("orders-dlq"))
        assertEquals(jsonObject("""{"SourceArn":"${arn("orders-dlq")}","MaxResults":10}"""), fixture.bodies("ListMessageMoveTasks").single())
        assertEquals(20L, provider.cancelMoveTask("task-1"))
        assertEquals(jsonObject("""{"TaskHandle":"task-1"}"""), fixture.bodies("CancelMessageMoveTask").single())
        assertEquals("task-2", provider.startMoveTask(MoveTaskStartRequest("orders-dlq")))
        assertEquals(jsonObject("""{"SourceArn":"${arn("orders-dlq")}"}"""), fixture.bodies("StartMessageMoveTask").single())
        invalid("Source and target are the same queue.") { provider.redrive("orders", "orders", null) }
    }

    @Test
    fun `maps SQS failures and preserves credential guidance`() {
        fun mapped(error: Throwable) = mapSqsError("GetQueueUrl", error) as RpcError
        for (code in listOf("QueueDoesNotExist", "AWS.SimpleQueueService.NonExistentQueue")) {
            val error = mapped(SqsError("safe text", 400, code))
            assertEquals("invalid_params", error.code)
            assertEquals("SQS queue not found.", error.message)
        }
        assertEquals("invalid_params", mapped(SqsError("safe text", 400, null)).code)
        assertEquals("not_permitted", mapped(SqsError("safe text", 403, null)).code)
        assertEquals("action_failed", mapped(SqsError("safe text", 502, null)).code)
        val sso = mapped(CredentialException(CredentialErrorCode.SSO_LOGIN_REQUIRED, "Run: aws sso login --profile example"))
        assertEquals("action_failed", sso.code)
        assertEquals("Run: aws sso login --profile example", sso.message)
        val mfa = mapped(CredentialException(CredentialErrorCode.MFA_REQUIRED, "AWS role requires MFA"))
        assertEquals("action_failed", mfa.code)
        assertEquals("AWS role requires MFA", mfa.message)
    }

    @Test
    fun `malformed redrive policy fails before receiving and failed batch delete is reported`() = runBlocking {
        val broken = Fixture(mapOf("GetQueueAttributes" to { jsonObject("""{"Attributes":{"RedrivePolicy":"{broken"}}""") }))
        val guardError = rpcError { broken.provider.getMessages(TEST_REGION, "orders", 1, requeue = true) }
        assertEquals("action_failed", guardError.code)
        assertEquals("SQS returned an invalid RedrivePolicy.", guardError.message)
        assertTrue(broken.bodies("ReceiveMessage").isEmpty())
        val fixture = Fixture(mapOf(
            "ReceiveMessage" to { jsonObject("""{"Messages":[{"MessageId":"message-1","ReceiptHandle":"receipt-1","Body":"example"}]}""") },
            "DeleteMessageBatch" to { jsonObject("""{"Failed":[{"Id":"0"}]}""") },
        ))
        val deleteError = rpcError { fixture.provider.getMessages(TEST_REGION, "orders", 1, requeue = false) }
        assertEquals("action_failed", deleteError.code)
        assertEquals("SQS failed to delete 1 of 1 messages in a batch.", deleteError.message)
    }

    private fun invalid(message: String, action: suspend () -> Unit) {
        val error = rpcError(action)
        assertEquals("invalid_params", error.code)
        assertEquals(message, error.message)
    }

    private fun rpcError(action: suspend () -> Unit): RpcError =
        assertThrows(RpcError::class.java) { runBlocking { action() } }

    private class Fixture(
        script: Map<String, (JsonObject) -> JsonObject> = emptyMap(),
        cloudwatchRates: Boolean = false,
    ) {
        private var time = Instant.parse("2026-12-09T01:05:00Z").toEpochMilli()
        private val base: Map<String, (JsonObject) -> JsonObject> = mapOf(
            "ListQueues" to { buildJsonObject { putJsonArray("QueueUrls") { queueNames.forEach { add(url(it)) } } } },
            "GetQueueUrl" to { body -> buildJsonObject { put("QueueUrl", url(body.getValue("QueueName").jsonPrimitive.content)) } },
            "GetQueueAttributes" to { body -> buildJsonObject {
                put("Attributes", attributes(body.getValue("QueueUrl").jsonPrimitive.content.substringAfterLast('/')))
            } },
        )
        private val transport = ScriptedSqsTransport((base + script).map { (action, reply) ->
            target(action) to { request: HttpRequestSpec ->
                HttpResponseSpec(200, reply(jsonObject(requireNotNull(request.body))).toString())
            }
        }.toMap())
        private val client = SqsClient(SqsClientConfig(TEST_REGION, endpoint), fakeCredentials(transport), transport) { time }
        val provider = SqsProvider(SqsConnectionConfig(TEST_REGION, endpoint, queuePrefix = "order", cloudwatchRates), client) { time }

        fun bodies(action: String) = transport.requests
            .filter { it.headers["x-amz-target"] == target(action) }
            .map { jsonObject(requireNotNull(it.body)) }

        fun advance(ms: Long) { time += ms }

        private fun target(action: String) =
            if (action == "GetMetricData") "GraniteServiceVersion20100801.$action" else "AmazonSQS.$action"
    }

    private companion object {
        const val endpoint = "http://localhost:29324/"
        val queueNames = listOf("orders", "orders-dlq", "payments.fifo")
        fun url(name: String) = "${endpoint}123456789012/$name"
        fun arn(name: String) = "arn:aws:sqs:$TEST_REGION:123456789012:$name"
        fun attributes(name: String) = buildJsonObject {
            put("QueueArn", arn(name))
            put("VisibilityTimeout", "45")
            put("MessageRetentionPeriod", "3600")
            put("DelaySeconds", "5")
            put("ApproximateNumberOfMessages", "20")
            put("ApproximateNumberOfMessagesNotVisible", "2")
            put("ApproximateNumberOfMessagesDelayed", "5")
            if (name == "orders") put("RedrivePolicy", """{"deadLetterTargetArn":"${arn("orders-dlq")}","maxReceiveCount":"3"}""")
            if (name.endsWith(".fifo")) put("FifoQueue", "true")
        }
    }
}
