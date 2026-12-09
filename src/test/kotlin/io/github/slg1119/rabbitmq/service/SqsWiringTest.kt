package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.aws.AwsEnv
import io.github.slg1119.rabbitmq.aws.systemAwsEnv
import io.github.slg1119.rabbitmq.client.HttpResponseSpec
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.domain.ACTIVE_PROFILE_KEY
import io.github.slg1119.rabbitmq.domain.PROFILES_KEY
import io.github.slg1119.rabbitmq.domain.awsSecretKey
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import kotlin.coroutines.EmptyCoroutineContext

@OptIn(ExperimentalCoroutinesApi::class)
class SqsWiringTest {
    private val host = WorkspaceHost()
    private val id = "sandbox"
    private val input = obj("""{
        "id":"sandbox","kind":"sqs","name":"Sandbox","url":"http://sqs.test","readOnly":false,
        "sqs":{"region":"us-east-1","auth":"keys","accessKeyId":"AKIDEXAMPLE00000","endpoint":"http://sqs.test"}
    }""")
    private val queueUrl = "http://sqs.test/123456789012/jobs"
    private val listRequests = mutableListOf<JsonObject>()
    private var listResponse = HttpResponseSpec(200, """{"QueueUrls":["$queueUrl"]}""")
    private val transport = HttpTransport { request ->
        if (request.url.startsWith("http://localhost:15672/api/")) {
            HttpResponseSpec(200, if (request.url.endsWith("/overview")) "{}" else "[]")
        } else {
            assertEquals("http://sqs.test/", request.url)
            when (request.headers["x-amz-target"]) {
                "AmazonSQS.ListQueues" -> {
                    listRequests.add(obj(requireNotNull(request.body)))
                    listResponse
                }
                "AmazonSQS.GetQueueAttributes" -> HttpResponseSpec(200, """{"Attributes":{
                    "QueueArn":"arn:aws:sqs:us-east-1:123456789012:jobs","ApproximateNumberOfMessages":"3"
                }}""")
                else -> fail("Unexpected SQS action")
            }
        }
    }

    @Test fun `a preseeded SQS profile polls every 30 seconds and keeps its provider until edited`() = runTest {
        host.storage.set(PROFILES_KEY, JsonArray(listOf(input)))
        host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive(id))
        host.secrets.set(awsSecretKey(id), """{"secretAccessKey":"fictional-key"}""")
        val worker = Worker(host, transport, backgroundScope)
        try {
            assertEquals("sqs", worker.profiles.connection().provider.kind)
            runCurrent()
            val snapshot = worker.snapshot("rmq.snapshot")
            assertEquals("ok", snapshot.status)
            assertEquals("sqs", snapshot.broker)
            assertEquals("jobs", snapshot.queues.single().name)
            val original = worker.service.connection().provider
            val initialPolls = listRequests.size
            advanceTimeBy(29_999)
            runCurrent()
            assertEquals(initialPolls, listRequests.size)
            advanceTimeBy(1)
            runCurrent()
            assertEquals(initialPolls + 1, listRequests.size)
            assertSame(original, worker.service.connection().provider)

            val edit = JsonObject(input + ("name" to JsonPrimitive("Edited sandbox")))
            worker.request("rmq.profiles.save", edit)
            val afterEdit = worker.service.connection().provider
            assertNotSame(original, afterEdit)
            worker.snapshot()
            assertSame(afterEdit, worker.service.connection().provider)
            worker.request("rmq.profiles.save", JsonObject(edit + ("secretAccessKey" to JsonPrimitive("fictional-new-key"))))
            assertNotSame(afterEdit, worker.service.connection().provider)
        } finally { worker.deactivate() }
    }

    @Test fun `the tester makes a single cheap probe and activation then polls SQS`() = runTest {
        val worker = Worker(host, transport, backgroundScope)
        try {
            val draft = JsonObject(input - "id" + ("secretAccessKey" to JsonPrimitive("fictional-key")))
            assertEquals(obj("""{"ok":true,"queues":1}"""), worker.request("rmq.testProfile", draft))
            assertEquals(listOf(obj("""{"MaxResults":1}""")), listRequests)
            listResponse = HttpResponseSpec(403, """{"message":"fictional-key"}""")
            assertEquals(obj("""{"ok":false,"error":"AWS sqs request failed (HTTP 403)."}"""), worker.request("rmq.testProfile", draft))
            listResponse = HttpResponseSpec(200, """{"QueueUrls":["$queueUrl"]}""")
            worker.request("rmq.profiles.save", draft)
            worker.request("rmq.profiles.activate", obj("""{"id":"sandbox"}"""))
            assertEquals("sqs", worker.snapshot("rmq.snapshot").broker)
        } finally { worker.deactivate() }
    }

    @Test fun `a missing key keeps SQS snapshot identity without calling a broker`() = runTest {
        host.storage.set(PROFILES_KEY, JsonArray(listOf(input)))
        host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive(id))
        val worker = Worker(host, HttpTransport { fail("Unexpected broker request") }, backgroundScope)
        try {
            val snapshot = worker.snapshot()
            assertEquals("error", snapshot.status)
            assertEquals("sqs", snapshot.broker)
            assertEquals(id, snapshot.profile?.id)
            assertTrue(snapshot.reasons.any { it.contains("No secret access key saved for Sandbox") })
        } finally { worker.deactivate() }
    }

    @Test fun `the tester preserves the SSO login instruction without sending a request`() = runTest {
        val service = RabbitService(host, transport, backgroundScope) { askMfa ->
            object : AwsEnv by systemAwsEnv(transport, askMfa) {
                override val env = emptyMap<String, String>()
                override val home = "/fictional"
                override fun readFile(path: String): String? = if (path.endsWith("/config")) """
                    [profile sandbox]
                    sso_start_url = https://sso.example.test/start
                    sso_region = us-east-1
                    sso_account_id = 123456789012
                    sso_role_name = Tester
                """.trimIndent() else null
            }
        }
        service.connections = ProfileConnectionSource(host, backgroundScope, EmptyCoroutineContext)
        service.start()
        try {
            val draft = JsonObject(input - "id" + ("sqs" to obj("""{"auth":"profile","awsProfile":"sandbox","region":"us-east-1"}""")))
            assertEquals(
                obj("""{"ok":false,"error":"Run: aws sso login --profile sandbox"}"""),
                service.registry.dispatch("rmq.testProfile", draft),
            )
            assertTrue(listRequests.isEmpty())
        } finally { service.stop() }
    }
}
