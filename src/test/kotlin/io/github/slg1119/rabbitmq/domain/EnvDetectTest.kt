package io.github.slg1119.rabbitmq.domain

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** Port of ui/src/env-detect.test.ts. */
class EnvDetectTest {
    @Test @DisplayName("parseDotenv: comments, export prefix, quotes and escapes") fun `parseDotenv - comments, export prefix, quotes and escapes`() {
        val vars = parseDotenv(listOf(
            "# a comment",
            "",
            "PLAIN=value",
            "export EXPORTED=yes",
            "SPACED = padded value   ",
            "INLINE=abc # trailing comment",
            "HASH=abc#not-a-comment",
            "SINGLE='keep # and \\n literally'",
            "DOUBLE=\"line\\nbreak \\\"q\\\" # kept\"",
            "EMPTY=",
            "MULTI=\"first",
            "second\"",
            "not a variable line",
            "PLAIN=overridden"
        ).joinToString("\n"))
        assertEquals("overridden", vars["PLAIN"])
        assertEquals("yes", vars["EXPORTED"])
        assertEquals("padded value", vars["SPACED"])
        assertEquals("abc", vars["INLINE"])
        assertEquals("abc#not-a-comment", vars["HASH"])
        assertEquals("keep # and \\n literally", vars["SINGLE"])
        assertEquals("line\nbreak \"q\" # kept", vars["DOUBLE"])
        assertEquals("", vars["EMPTY"])
        assertEquals("first\nsecond", vars["MULTI"])
        assertFalse(vars.keys.contains("not"))
    }

    @Test fun `parseDotenv handles CRLF and a BOM`() {
        assertEquals(mapOf("A" to "1", "B" to "2"), parseDotenv("\uFEFFA=1\r\nB=\"2\"\r\n"))
    }

    @Test @DisplayName("mergeEnv: the first file to set a variable wins") fun `mergeEnv - the first file to set a variable wins`() {
        assertEquals(mapOf("A" to "env", "B" to "", "C" to "local", "D" to "dev"),
            mergeEnv(listOf(mapOf("A" to "env", "B" to ""), mapOf("A" to "local", "C" to "local"), mapOf("C" to "dev", "D" to "dev"))))
    }

    @Test fun `amqp URL maps to the management port, with URL-encoded user, password and vhost`() {
        val b = detectBroker(mapOf("RABBITMQ_URL" to "amqp://app%40corp:p%40ss%3Aw0rd@mq.internal:5672/orders%2Fv2"))
        assertEquals(DetectedBroker("http://mq.internal:15672", "app@corp", "p@ss:w0rd", "orders/v2", "RABBITMQ_URL"), b)
    }

    @Test @DisplayName("%2F is the \"/\" vhost; no path or a bare slash means all vhosts") fun `%2F is the slash vhost - no path or a bare slash means all vhosts`() {
        assertEquals("/", detectBroker(mapOf("AMQP_URL" to "amqp://guest:guest@localhost:5672/%2F"))?.vhost)
        assertEquals("", detectBroker(mapOf("AMQP_URL" to "amqp://guest:guest@localhost:5672/"))?.vhost)
        assertEquals("", detectBroker(mapOf("AMQP_URL" to "amqp://localhost"))?.vhost)
        assertEquals("guest", detectBroker(mapOf("AMQP_URL" to "amqp://localhost"))?.username)
    }

    @Test fun `amqps and port 5671 map to https on 15671`() {
        assertEquals("https://bunny.cloudamqp.com:15671", detectBroker(mapOf("CLOUDAMQP_URL" to "amqps://u:p@bunny.cloudamqp.com/vh"))?.url)
        assertEquals("https://host:15671", detectBroker(mapOf("AMQP_URL" to "amqp://u:p@host:5671/"))?.url)
    }

    @Test @DisplayName("an explicit management URL wins for the URL; credentials come from the AMQP URL") fun `an explicit management URL wins for the URL - credentials come from the AMQP URL`() {
        val b = detectBroker(mapOf("RABBITMQ_MANAGEMENT_URL" to "https://admin.example.com:8443", "RABBITMQ_URL" to "amqp://svc:secret@mq:5672/app"))
        assertEquals(DetectedBroker("https://admin.example.com:8443", "svc", "secret", "app", "RABBITMQ_MANAGEMENT_URL"), b)
        // Credentials inside the management URL are stripped from it.
        assertEquals("http://host:15672", detectBroker(mapOf("RABBITMQ_MANAGEMENT_URL" to "http://a:b@host:15672/"))?.url)
    }

    @Test @DisplayName("RABBITMQ_URL priority over AMQP_URL and CLOUDAMQP_URL; http RABBITMQ_URL counts as management") fun `RABBITMQ_URL priority over AMQP_URL and CLOUDAMQP_URL - http RABBITMQ_URL counts as management`() {
        assertEquals("http://first:15672", detectBroker(mapOf("AMQP_URL" to "amqp://second", "RABBITMQ_URL" to "amqp://first"))?.url)
        assertEquals("http://mgmt:15672", detectBroker(mapOf("RABBITMQ_URL" to "http://mgmt:15672"))?.url)
    }

    @Test fun `host, port, user, password and vhost variables`() {
        assertEquals(DetectedBroker("http://rabbit:15672", "u", "p", "/", "RABBITMQ_HOST"),
            detectBroker(mapOf("RABBITMQ_HOST" to "rabbit", "RABBITMQ_PORT" to "5672", "RABBITMQ_USER" to "u", "RABBITMQ_PASS" to "p", "RABBITMQ_VHOST" to "%2F")))
        assertEquals("https://rabbit:15671", detectBroker(mapOf("RABBITMQ_HOST" to "rabbit", "RABBITMQ_PORT" to "5671"))?.url)
        assertEquals("http://rabbit:15672", detectBroker(mapOf("RABBITMQ_HOST" to "rabbit", "RABBITMQ_PORT" to "15672"))?.url)
        assertEquals("alt", detectBroker(mapOf("RABBITMQ_HOST" to "rabbit", "RABBITMQ_USERNAME" to "alt", "RABBITMQ_PASSWORD" to "pw"))?.username)
        // Separate variables override the URL's parts.
        val b = detectBroker(mapOf("RABBITMQ_URL" to "amqp://a:b@h/v", "RABBITMQ_USER" to "x", "RABBITMQ_PASSWORD" to "y", "RABBITMQ_VHOST" to "w"))
        assertEquals(listOf("x", "y", "w"), listOf(b?.username, b?.password, b?.vhost))
    }

    @Test fun `nothing usable answers null`() {
        assertNull(detectBroker(emptyMap()))
        assertNull(detectBroker(mapOf("DATABASE_URL" to "postgres://x")))
        assertNull(detectBroker(mapOf("RABBITMQ_URL" to "redis://nope")))
    }

    @Test fun `WSL and remote workspaces are not read`() {
        assertTrue(isWslPath("\\\\wsl.localhost\\Ubuntu\\home\\me"))
        assertTrue(isWslPath("\\\\WSL$\\Ubuntu\\x"))
        assertTrue(isWslPath("//wsl.localhost/Ubuntu/x"))
        assertFalse(isWslPath("/home/me/repo"))
        assertTrue(isLocalWorkspace("local", "/repo"))
        assertTrue(isLocalWorkspace(null, "C:\\repo"))
        assertFalse(isLocalWorkspace("ssh:box", "/repo"))
        assertFalse(isLocalWorkspace("local", "//wsl.localhost/Ubuntu/repo"))
    }
}
