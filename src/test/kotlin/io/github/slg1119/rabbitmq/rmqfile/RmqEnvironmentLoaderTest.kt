package io.github.slg1119.rabbitmq.rmqfile

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

class RmqEnvironmentLoaderTest {
    @TempDir lateinit var root: Path

    @Test fun missingFiles() {
        assertEquals(RmqEnvironmentLoader.Result(emptyMap()), RmqEnvironmentLoader.load(root))
    }

    @Test fun invalidJson() {
        Files.writeString(root.resolve(RmqEnvironmentLoader.PRIVATE), "{")
        val result = RmqEnvironmentLoader.load(root)
        assertTrue(result.environments.isEmpty())
        assertEquals("rmq-env.private.json contains an invalid environment definition.", result.error)
    }

    @Test fun privateOverridesShared() {
        Files.writeString(root.resolve(RmqEnvironmentLoader.SHARED), """{"dev":{"id":"shared","region":"local"}}""")
        Files.writeString(root.resolve(RmqEnvironmentLoader.PRIVATE), """{"dev":{"id":"private"},"staging":{"id":"stage"}}""")
        val loaded = RmqEnvironmentLoader.load(root)
        assertNull(loaded.error)
        assertEquals(mapOf("id" to "private", "region" to "local"), loaded.environments["dev"])
        assertEquals(mapOf("id" to "stage"), loaded.environments["staging"])
    }
}
