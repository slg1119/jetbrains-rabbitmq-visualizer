package io.github.slg1119.rabbitmq.dev

import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class FixtureTransportTest {
    @Test fun `fixture routes accept topology writes`() = runTest {
        val transport = FixtureTransport()
        for ((method, path, status) in listOf(
            Triple("PUT", "/api/exchanges/%2F/my%20exchange", 201),
            Triple("DELETE", "/api/exchanges/%2F/my%20exchange?if-unused=true", 204),
            Triple("POST", "/api/bindings/%2F/e/my%20exchange/q/jobs", 201),
            Triple("DELETE", "/api/bindings/%2F/e/my%20exchange/e/events/~", 204)
        )) {
            val response = transport.send(HttpRequestSpec(method, "http://fixture.invalid$path", emptyMap(), null, 4000))
            assertEquals(status, response.status)
        }
    }
}
