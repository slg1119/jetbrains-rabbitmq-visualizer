package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.core.SecretStore
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.Profile
import io.github.slg1119.rabbitmq.domain.awsSecretKey
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

data class AwsSecret(val secretAccessKey: String, val sessionToken: String? = null) {
    override fun toString(): String = "AwsSecret(redacted)"
}

internal fun awsCredentials(input: JsonObject, stored: AwsSecret?): AwsSecret? {
    fun field(name: String): String? {
        val value = input[name] ?: return null
        if (value !is JsonPrimitive || !value.isString) throw failure("invalid_params", "$name must be a string.")
        return value.content.ifEmpty { null }
    }

    val key = field("secretAccessKey") ?: stored?.secretAccessKey
    val token = field("sessionToken") ?: stored?.sessionToken
    return key?.let { AwsSecret(it, token) }
}

suspend fun SecretStore.readAwsSecret(profile: Profile): AwsSecret? {
    if (profile.sqs?.auth != "keys") return null
    return try {
        val raw = get(awsSecretKey(profile.id)) ?: return null
        val input = RmqJson.parseToJsonElement(raw) as? JsonObject ?: return null
        awsCredentials(input, null)
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        null
    }
}

internal suspend fun SecretStore.writeAwsSecret(id: String, secret: AwsSecret) {
    val json = buildJsonObject {
        put("secretAccessKey", secret.secretAccessKey)
        secret.sessionToken?.let { put("sessionToken", it) }
    }
    try {
        set(awsSecretKey(id), json.toString())
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        throw failure("action_failed", "Could not store SQS credentials.")
    }
}
