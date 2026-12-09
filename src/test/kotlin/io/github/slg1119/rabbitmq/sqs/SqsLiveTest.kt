package io.github.slg1119.rabbitmq.sqs

import io.github.slg1119.rabbitmq.aws.CredentialProvider
import io.github.slg1119.rabbitmq.aws.CredentialSource
import io.github.slg1119.rabbitmq.aws.systemAwsEnv
import io.github.slg1119.rabbitmq.broker.BrokerPublishInput
import io.github.slg1119.rabbitmq.broker.QueueOptions
import io.github.slg1119.rabbitmq.client.DeleteQueueOptions
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.client.JdkHttpTransport
import io.github.slg1119.rabbitmq.client.PublishInput
import io.github.slg1119.rabbitmq.core.DEFAULT_CONFIG
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.domain.RawData
import io.github.slg1119.rabbitmq.domain.summarize
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test
import java.net.URI

class SqsLiveTest {
    @Test
    fun `round trip with local ElasticMQ`() {
        val configuredEndpoint = System.getenv("SQS_TEST_ENDPOINT")
        assumeTrue(configuredEndpoint != null, "Set SQS_TEST_ENDPOINT to run the local ElasticMQ check")
        val endpoint = URI.create(requireNotNull(configuredEndpoint)).parseServerAuthority()
        require(endpoint.scheme in setOf("http", "https") &&
            endpoint.host in setOf("localhost", "127.0.0.1") && endpoint.userInfo == null
        ) { "SQS_TEST_ENDPOINT must be an HTTP(S) URL on localhost or 127.0.0.1" }

        val http = JdkHttpTransport()
        val transport = HttpTransport { request ->
            val target = URI.create(request.url)
            check(target.scheme == endpoint.scheme && target.rawAuthority == endpoint.rawAuthority) {
                "Request left the local ElasticMQ endpoint"
            }
            http.send(request.copy(headers = request.headers - "host", timeoutMs = 3_000))
        }
        val region = "us-east-1"
        val url = endpoint.toASCIIString()
        val credentials = CredentialProvider(CredentialSource.Keys("elasticmq-test", "fictional-secret"), systemAwsEnv(transport))
        val provider = SqsProvider(SqsConnectionConfig(region, url), SqsClient(SqsClientConfig(region, url), credentials, transport))

        runBlocking {
            val orders = "orders"
            val dlq = "orders-dlq"
            val fifo = "payments.fifo"
            val expected = setOf(orders, dlq, fifo)
            val created = mutableListOf<String>()
            suspend fun create(name: String, options: QueueOptions = QueueOptions()) {
                provider.declareQueue(region, name, options)
                created += name
            }
            suspend fun publish(name: String, payload: String, options: SqsPublishOptions? = null) =
                provider.publish(BrokerPublishInput(PublishInput(region, routingKey = name, payload = payload), options))
            suspend fun ready(name: String) = provider.queueDetail(region, name).getValue("ready").jsonPrimitive.long

            var failure: Throwable? = null
            try {
                // 1. Create Standard, dead-letter and FIFO queues.
                assertTrue(waitForEndpoint(provider).queues.none { it.name in expected }, "Test queues already exist")
                create(dlq)
                create(orders, QueueOptions(arguments = buildJsonObject {
                    put("deadLetterQueue", dlq)
                    put("maxReceiveCount", 2)
                }))
                create(fifo, QueueOptions(arguments = buildJsonObject { put("fifo", true) }))

                // 2. Discover the queues and mark the linked DLQ without a name pattern.
                val raw = provider.fetchRaw()
                assertTrue(raw.queues.map { it.name }.containsAll(expected))
                val snapshot = summarize(raw, DEFAULT_CONFIG.copy(dlqPattern = ""), emptyList(), System.currentTimeMillis())
                val deadLetter = snapshot.queues.single { it.name == dlq }
                assertTrue(deadLetter.isDlq)
                assertEquals(listOf(orders), deadLetter.sqs?.sourceQueues)

                // 3. Publish three orders.
                repeat(3) { index -> assertTrue(publish(orders, "order-$index").routed) }
                assertEquals(3L, ready(orders))

                // 4. Refuse an unforced peek and allow a forced peek.
                assertInvalid("after 2 receives") { provider.getMessages(region, orders, 1, requeue = true) }
                assertEquals(1, provider.getMessages(region, orders, 1, requeue = true, force = true).size)
                assertEquals(3L, ready(orders))

                // 5. Acknowledge and remove one order.
                assertEquals(1, provider.getMessages(region, orders, 1, requeue = false).size)
                assertEquals(2L, ready(orders))

                // 6. Publish to FIFO with a group and deduplication ID.
                assertTrue(publish(fifo, "payment", SqsPublishOptions("payments", "payment-1")).routed)
                assertEquals(1L, ready(fifo))

                // 7. Purge and enforce the cooldown.
                provider.purgeQueue(region, orders)
                assertEquals(0L, ready(orders))
                assertInvalid("once every 60 s") { provider.purgeQueue(region, orders) }
            } catch (error: Throwable) {
                failure = error
                throw error
            } finally {
                // 8. Delete each queue created by this test, even if an assertion fails.
                val cleanupErrors = created.asReversed().mapNotNull { name ->
                    runCatching { provider.deleteQueue(region, name, DeleteQueueOptions()) }.exceptionOrNull()
                }
                if (cleanupErrors.isNotEmpty()) {
                    val primary = failure ?: AssertionError("Could not delete all test queues")
                    cleanupErrors.forEach(primary::addSuppressed)
                    if (failure == null) throw primary
                }
            }
        }
    }

    private suspend fun waitForEndpoint(provider: SqsProvider): RawData {
        repeat(19) {
            try {
                return provider.fetchRaw()
            } catch (error: SqsError) {
                if (error.status != null) throw error
                delay(250)
            }
        }
        return provider.fetchRaw()
    }

    private suspend fun assertInvalid(message: String, action: suspend () -> Unit) {
        val error = assertInstanceOf(RpcError::class.java, runCatching { action() }.exceptionOrNull())
        assertEquals("invalid_params", error.code)
        assertTrue(error.message.orEmpty().contains(message), error.message)
    }
}
