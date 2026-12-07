package io.github.slg1119.rabbitmq.core

import io.github.slg1119.rabbitmq.client.ApiError
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class RpcErrorTest {
    @Test fun `text accepts string`() = assertEquals(" a ", text(JsonPrimitive(" a "), "key"))
    @Test fun `text refuses blank`() { assertThrows(RpcError::class.java) { text(JsonPrimitive("  "), "key") } }
    @Test fun `text refuses non-string`() { assertThrows(RpcError::class.java) { text(JsonPrimitive(3), "key") } }
    @Test fun `text allows empty`() = assertEquals("", text(JsonPrimitive(""), "key", true))
    @Test fun `record accepts null`() = assertNull(record(JsonNull, "headers") { false })
    @Test fun `record refuses array`() { assertThrows(RpcError::class.java) { record(JsonArray(emptyList()), "headers") { true } } }
    @Test fun `record refuses unsupported value`() {
        assertThrows(RpcError::class.java) { record(buildJsonObject { put("x", 1) }, "headers") { false } }
    }
    @Test fun `record accepts valid object`() {
        val obj = buildJsonObject { put("x", 1) }
        assertEquals(obj, record(obj, "headers") { true })
    }
    @Test fun `404 not found hint`() {
        val e = mapError("Read", ApiError("details", 404))
        assertEquals("invalid_params", e.code)
        assertEquals("Read failed: not found (it may have been deleted, or the vhost is wrong). details", e.message)
    }
    @Test fun `400 rejected`() = assertEquals("invalid_params", mapError("Read", ApiError("details", 400)).code)
    @Test fun `401 authentication`() = assertEquals("not_permitted", mapError("Read", ApiError("details", 401)).code)
    @Test fun `403 permission`() = assertEquals("not_permitted", mapError("Read", ApiError("details", 403)).code)
    @Test fun `500 returned error`() = assertEquals("action_failed", mapError("Read", ApiError("details", 500)).code)
    @Test fun `unreachable`() = assertEquals("action_failed", mapError("Read", ApiError("details", null)).code)
    @Test fun `ordinary exception`() = assertEquals("action_failed", mapError("Read", IllegalStateException("details")).code)
    @Test fun `existing rpc error`() {
        val error = failure("not_permitted", "Read-only")
        assertSame(error, mapError("Read", error))
    }
}
