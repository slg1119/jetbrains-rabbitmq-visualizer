package io.github.slg1119.rabbitmq.sqs

import io.github.slg1119.rabbitmq.aws.AwsCredentials
import io.github.slg1119.rabbitmq.aws.CredentialProvider
import io.github.slg1119.rabbitmq.aws.CredentialSource
import io.github.slg1119.rabbitmq.aws.SignInput
import io.github.slg1119.rabbitmq.aws.SigV4
import io.github.slg1119.rabbitmq.aws.systemAwsEnv
import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import io.github.slg1119.rabbitmq.client.HttpResponseSpec
import io.github.slg1119.rabbitmq.client.HttpTransport
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList

internal const val TEST_REGION = "us-east-1"
internal val testInstant: Instant = Instant.parse("2026-12-09T01:02:03Z")
private val testKeys = AwsCredentials("AKIDEXAMPLE", "fictional-secret", "fictional-token")

internal fun fakeCredentials(transport: HttpTransport) = CredentialProvider(
    CredentialSource.Keys(testKeys.accessKeyId, testKeys.secretAccessKey, testKeys.sessionToken),
    systemAwsEnv(transport),
)

internal fun jsonObject(text: String): JsonObject = Json.parseToJsonElement(text).jsonObject

internal class ScriptedSqsTransport(
    private val routes: Map<String, (HttpRequestSpec) -> HttpResponseSpec>,
) : HttpTransport {
    val requests = CopyOnWriteArrayList<HttpRequestSpec>()

    override suspend fun send(request: HttpRequestSpec): HttpResponseSpec {
        requests += request
        val target = request.headers.getValue("x-amz-target")
        val reply = requireNotNull(routes[target]) { "Unexpected target $target" }
        return reply(request)
    }
}

class SqsClientTest {
    @Test
    fun `SQS sends signed JSON to the regional endpoint`() = runBlocking {
        val transport = ScriptedSqsTransport(mapOf("AmazonSQS.ListQueues" to {
            HttpResponseSpec(200, """{"QueueUrls":[]}""")
        }))
        val client = client(transport)
        val body = """{"QueueNamePrefix":"orders"}"""
        assertEquals(jsonObject("""{"QueueUrls":[]}"""), client.call("ListQueues", jsonObject(body)))
        val request = transport.requests.single()
        val url = "https://sqs.us-east-1.amazonaws.com/"
        val headers = mapOf("x-amz-target" to "AmazonSQS.ListQueues", "content-type" to "application/x-amz-json-1.0")
        assertEquals(url, request.url)
        assertEquals("POST", request.method)
        assertEquals(body, request.body)
        headers.forEach { (key, value) -> assertEquals(value, request.headers[key]) }
        val signed = SigV4.sign(SignInput("POST", url, headers, body, TEST_REGION, "sqs", testKeys, testInstant))
        assertTrue(signed["authorization"] == request.headers["authorization"])
    }

    @Test
    fun `SQS uses the custom endpoint and CloudWatch uses its regional target`() = runBlocking {
        val transport = ScriptedSqsTransport(mapOf(
            "AmazonSQS.ListQueues" to { HttpResponseSpec(200, "") },
            "GraniteServiceVersion20100801.GetMetricData" to { HttpResponseSpec(200, "") },
        ))
        val client = client(transport, "http://localhost:29324/sqs")
        assertEquals(jsonObject("{}"), client.call("ListQueues", jsonObject("{}")))
        assertEquals(jsonObject("{}"), client.cloudwatch("GetMetricData", jsonObject("{}")))
        val (sqs, cloudwatch) = transport.requests
        assertEquals("http://localhost:29324/sqs", sqs.url)
        assertTrue("/sqs/" in sqs.headers.getValue("authorization"))
        assertEquals("https://monitoring.us-east-1.amazonaws.com/", cloudwatch.url)
        assertTrue("/monitoring/" in cloudwatch.headers.getValue("authorization"))
    }

    @Test
    fun `SQS normalizes error codes and omits credentials from errors`() = runBlocking {
        val transport = ScriptedSqsTransport(mapOf("AmazonSQS.GetQueueUrl" to {
            HttpResponseSpec(400, """{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"${testKeys.secretAccessKey} ${testKeys.sessionToken}"}""")
        }))
        val error = assertThrows(SqsError::class.java) { runBlocking { client(transport).call("GetQueueUrl", jsonObject("{}")) } }
        assertEquals(400, error.status)
        assertEquals("QueueDoesNotExist", error.awsCode)
        assertEquals("AWS sqs request failed (HTTP 400).", error.message)
        assertNull(error.cause)
    }

    @Test
    fun `SQS drops credential echoes from codes and transport errors`() = runBlocking {
        val transport = ScriptedSqsTransport(mapOf(
            "AmazonSQS.GetQueueUrl" to { HttpResponseSpec(403, """{"Code":"Invalid.${testKeys.accessKeyId}"}""") },
            "AmazonSQS.ListQueues" to { error(testKeys.secretAccessKey) },
            "AmazonSQS.DeleteQueue" to { HttpResponseSpec(200, testKeys.sessionToken.orEmpty()) },
        ))
        val client = client(transport)
        val echoedCode = assertThrows(SqsError::class.java) { runBlocking { client.call("GetQueueUrl", jsonObject("{}")) } }
        assertNull(echoedCode.awsCode)
        val network = assertThrows(SqsError::class.java) { runBlocking { client.call("ListQueues", jsonObject("{}")) } }
        assertEquals("Could not complete the AWS sqs request.", network.message)
        assertNull(network.cause)
        val invalid = assertThrows(SqsError::class.java) { runBlocking { client.call("DeleteQueue", jsonObject("{}")) } }
        assertEquals("AWS sqs returned invalid JSON.", invalid.message)
        assertNull(invalid.cause)
    }

    private fun client(transport: HttpTransport, endpoint: String? = null) =
        SqsClient(SqsClientConfig(TEST_REGION, endpoint), fakeCredentials(transport), transport, testInstant::toEpochMilli)
}
