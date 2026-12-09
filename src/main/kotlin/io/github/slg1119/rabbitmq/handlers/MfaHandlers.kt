package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.aws.CredentialErrorCode
import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.core.Host
import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.sqs.MfaRequired
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.serialization.json.*
import java.util.UUID

object MfaHandlers : HandlerGroup {
    private val codePattern = Regex("[0-9]{6}")

    override fun register(service: RabbitService) {
        service.registry.handle("rmq.mfaCode") { raw ->
            val input = raw as? JsonObject
            val id = (input?.get("requestId") as? JsonPrimitive)?.takeIf { it.isString }?.content
            val codeValue = input?.get("code")
            val code = (codeValue as? JsonPrimitive)?.takeIf { it.isString }?.content
            if (id == null || (codeValue != JsonNull && (code == null || !codePattern.matches(code)))) {
                throw failure("invalid_params", "Give an MFA request ID and a six-digit code, or cancel with null.")
            }
            service.mfaPrompts.answer(id, code)
            buildJsonObject { put("ok", true) }
        }
    }
}

internal class MfaPrompts(private val host: Host, private val scope: CoroutineScope) {
    private class Prompt(val request: MfaRequired, val result: CompletableDeferred<String?> = CompletableDeferred())
    private val pending = mutableMapOf<String, Prompt>()

    suspend fun ask(serial: String, profile: String): String {
        val (prompt, created) = synchronized(pending) {
            val existing = pending[profile]
            if (existing != null) existing to false
            else {
                val next = Prompt(MfaRequired(UUID.randomUUID().toString(), profile, serial))
                pending[profile] = next
                next to true
            }
        }
        if (created) {
            val timer = scope.launch { delay(120_000) }
            timer.invokeOnCompletion { finish(prompt, null) }
            prompt.result.invokeOnCompletion { timer.cancel() }
            try {
                if (!prompt.result.isCompleted) {
                    host.emit("rmq.mfaRequired", RmqJson.encodeToJsonElement(MfaRequired.serializer(), prompt.request))
                }
            } catch (e: CancellationException) {
                finish(prompt, null)
                throw e
            } catch (_: Exception) {
                finish(prompt, null)
            }
        }
        return prompt.result.await() ?: throw CredentialException(
            CredentialErrorCode.MFA_REQUIRED, "Could not obtain AWS MFA code", profile,
        )
    }

    fun answer(requestId: String, code: String?) {
        val prompt = synchronized(pending) { pending.values.find { it.request.requestId == requestId } }
        if (prompt != null) finish(prompt, code)
    }

    fun cancelAll() {
        val prompts = synchronized(pending) { pending.values.toList() }
        prompts.forEach { finish(it, null) }
    }

    private fun finish(prompt: Prompt, code: String?) {
        val removed = synchronized(pending) { pending.remove(prompt.request.profile, prompt) }
        if (removed) prompt.result.complete(code)
    }
}
