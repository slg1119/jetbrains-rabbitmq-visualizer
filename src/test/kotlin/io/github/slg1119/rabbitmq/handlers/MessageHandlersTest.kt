package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.client.FakeTransport
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class MessageHandlersTest {
    @Test fun `peek and search refuse readOnly without a transport request`() = runTest {
        val host = TestHost()
        host.settings.set("readOnly", JsonPrimitive(true))
        val transport = FakeTransport(emptyMap())
        val service = RabbitService(host, transport, backgroundScope)
        MessageHandlers.register(service)
        val input = buildJsonObject { put("vhost", "/"); put("queue", "jobs") }
        for (name in listOf("rmq.peek", "rmq.searchFetch")) {
            val error = runCatching { service.registry.dispatch(name, input) }.exceptionOrNull() as RpcError
            assertEquals("not_permitted", error.code)
        }
        assertTrue(transport.requests.isEmpty())
    }
}
