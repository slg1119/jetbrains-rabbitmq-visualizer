package io.github.slg1119.rabbitmq.sqs

import io.github.slg1119.rabbitmq.aws.AwsCredentials
import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.aws.CredentialProvider
import io.github.slg1119.rabbitmq.aws.SignInput
import io.github.slg1119.rabbitmq.aws.SigV4
import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.client.JdkHttpTransport
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.net.URI
import java.time.Instant

class SqsError(message: String, val status: Int?, val awsCode: String?) : Exception(message)

data class SqsClientConfig(val region: String, val endpoint: String? = null)

class SqsClient(
    private val cfg: SqsClientConfig,
    private val credentials: CredentialProvider,
    private val transport: HttpTransport,
    private val now: () -> Long = System::currentTimeMillis,
) {
    suspend fun call(action: String, body: JsonObject): JsonObject =
        request("sqs", "AmazonSQS.$action", body)

    suspend fun cloudwatch(action: String, body: JsonObject): JsonObject =
        request("monitoring", "GraniteServiceVersion20100801.$action", body)

    private suspend fun request(service: String, target: String, input: JsonObject): JsonObject {
        val keys = try {
            credentials.get()
        } catch (error: CredentialException) {
            throw error
        } catch (error: CancellationException) {
            throw error
        } catch (_: Exception) {
            throw unreachable(service)
        }
        val response = try {
            val url = requestUrl(service)
            val body = input.toString()
            val headers = SigV4.sign(SignInput(
                method = "POST",
                url = url,
                headers = mapOf("content-type" to "application/x-amz-json-1.0", "x-amz-target" to target),
                body = body,
                region = cfg.region,
                service = service,
                credentials = keys,
                now = Instant.ofEpochMilli(now()),
            ))
            // The JDK transport supplies Host from the URL after it has been signed.
            val requestHeaders = if (transport is JdkHttpTransport) headers - "host" else headers
            transport.send(HttpRequestSpec("POST", url, requestHeaders, body, 30_000))
        } catch (error: CancellationException) {
            throw error
        } catch (_: Exception) {
            throw unreachable(service)
        }
        val parsed = parseObject(response.body)
        if (response.status !in 200..299) {
            throw SqsError(
                "AWS $service request failed (HTTP ${response.status}).",
                response.status,
                parsed?.let { safeErrorCode(it, keys) },
            )
        }
        if (response.body.isBlank()) return JsonObject(emptyMap())
        return parsed ?: throw SqsError("AWS $service returned invalid JSON.", response.status, null)
    }

    private fun requestUrl(service: String): String {
        val endpoint = cfg.endpoint?.takeIf { service == "sqs" && it.isNotEmpty() }
            ?: return "https://$service.${cfg.region}.amazonaws.com/"
        val uri = URI.create(endpoint).normalize()
        if (uri.rawPath != "") return uri.toASCIIString()
        return buildString {
            append(uri.scheme).append("://").append(uri.rawAuthority).append('/')
            uri.rawQuery?.let { append('?').append(it) }
            uri.rawFragment?.let { append('#').append(it) }
        }
    }
}

private val errorCodePattern = Regex("[A-Za-z][A-Za-z0-9.]{0,99}")

private fun parseObject(body: String): JsonObject? = try {
    Json.parseToJsonElement(body) as? JsonObject
} catch (_: IllegalArgumentException) {
    null
}

private fun safeErrorCode(body: JsonObject, keys: AwsCredentials): String? {
    val value = sequenceOf("__type", "code", "Code").mapNotNull { body[it] }.firstOrNull { it != JsonNull }
    val code = (value as? JsonPrimitive)?.takeIf { it.isString }?.content?.substringAfterLast('#')
        ?: return null
    if (!errorCodePattern.matches(code)) return null
    return code.takeUnless {
        listOfNotNull(keys.accessKeyId, keys.secretAccessKey, keys.sessionToken)
            .any { key -> key.isNotEmpty() && code.contains(key) }
    }
}

private fun unreachable(service: String) = SqsError("Could not complete the AWS $service request.", null, null)
