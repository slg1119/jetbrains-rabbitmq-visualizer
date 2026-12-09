package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.aws.CredentialErrorCode
import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.core.TestHost
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@OptIn(ExperimentalCoroutinesApi::class)
class MfaHandlersTest {
    private val host = TestHost()
    private val serial = "arn:aws:iam::123456789012:mfa/tester"
    private val transport = HttpTransport { error("Unexpected network request") }

    @Test fun `one prompt is shared and only its matching request ID can answer it`() = runTest {
        val service = RabbitService(host, transport, backgroundScope)
        MfaHandlers.register(service)
        val first = async { service.mfaPrompts.ask(serial, "sandbox") }
        val second = async { service.mfaPrompts.ask(serial, "sandbox") }
        runCurrent()

        val (event, value) = host.emits.single()
        assertEquals("rmq.mfaRequired", event)
        val prompt = value.jsonObject
        assertEquals(JsonPrimitive("sandbox"), prompt["profile"])
        assertEquals(JsonPrimitive(serial), prompt["serial"])
        suspend fun answer(id: JsonElement, code: JsonElement) = service.registry.dispatch(
            "rmq.mfaCode", buildJsonObject { put("requestId", id); put("code", code) },
        )
        answer(JsonPrimitive("stale-id"), JsonPrimitive("123456"))
        runCurrent()
        assertFalse(first.isCompleted)
        assertFalse(second.isCompleted)
        val invalid = runCatching { answer(prompt.getValue("requestId"), JsonPrimitive("bad")) }.exceptionOrNull() as RpcError
        assertEquals("invalid_params", invalid.code)
        assertEquals(JsonPrimitive(true), answer(prompt.getValue("requestId"), JsonPrimitive("123456")).jsonObject["ok"])
        assertEquals("123456", first.await())
        assertEquals("123456", second.await())
        assertEquals(1, host.emits.size)
    }

    @Test fun `cancel and timeout yield MFA_REQUIRED and a later request opens a fresh prompt`() = runTest {
        val service = RabbitService(host, transport, backgroundScope)
        MfaHandlers.register(service)
        suspend fun ask() = runCatching { service.mfaPrompts.ask(serial, "sandbox") }.exceptionOrNull() as CredentialException

        val cancelled = async { ask() }
        runCurrent()
        val firstId = host.emits.single().second.jsonObject.getValue("requestId")
        service.registry.dispatch("rmq.mfaCode", buildJsonObject { put("requestId", firstId); put("code", JsonNull) })
        assertEquals(CredentialErrorCode.MFA_REQUIRED, cancelled.await().code)

        val timedOut = async { ask() }
        runCurrent()
        assertNotEquals(firstId, host.emits.last().second.jsonObject["requestId"])
        advanceTimeBy(119_999)
        runCurrent()
        assertFalse(timedOut.isCompleted)
        advanceTimeBy(1)
        runCurrent()
        assertEquals(CredentialErrorCode.MFA_REQUIRED, timedOut.await().code)
    }
}
