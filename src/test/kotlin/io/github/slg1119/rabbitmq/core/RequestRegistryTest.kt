package io.github.slg1119.rabbitmq.core

import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class RequestRegistryTest {
    @Test fun `dispatch`() = runTest {
        val registry = RequestRegistry()
        registry.handle("echo") { it ?: JsonNull }
        assertEquals(JsonPrimitive("x"), registry.dispatch("echo", JsonPrimitive("x")))
        assertEquals(setOf("echo"), registry.names())
    }
    @Test fun `unknown name`() = runTest {
        val error = runCatching { RequestRegistry().dispatch("missing", null) }.exceptionOrNull() as RpcError
        assertEquals("not_found", error.code)
        assertEquals("Unknown request missing", error.message)
    }
    @Test fun `duplicate`() {
        val registry = RequestRegistry()
        registry.handle("echo") { JsonNull }
        assertThrows(IllegalStateException::class.java) { registry.handle("echo") { JsonNull } }
    }
}
