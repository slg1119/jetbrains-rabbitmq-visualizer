package io.github.slg1119.rabbitmq.ide

import io.github.slg1119.rabbitmq.bridge.MessageText
import io.github.slg1119.rabbitmq.core.RpcError
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

class RmqFileWriterTest {
    @Test fun createsFoldersAndNeverOverwrites(@TempDir root: Path) {
        val title = "../orders:created?"
        val paths = (1..3).map { writeRmqFile(root, MessageText(title, "message $it")) }
        assertEquals(listOf("orderscreated.rmq", "orderscreated (2).rmq", "orderscreated (3).rmq"),
            paths.map { it.fileName.toString() })
        for ((i, path) in paths.withIndex()) {
            assertEquals(root.resolve("rabbitmq/messages"), path.parent)
            assertEquals("message ${i + 1}", Files.readString(path))
        }
        assertEquals("message.rmq", writeRmqFile(root, MessageText("../", "hello")).fileName.toString())
        assertTrue(Files.exists(writeRmqFile(root, MessageText("주".repeat(120), "hello"))))
    }

    @Test fun refusesDirectorySymlink(@TempDir root: Path) {
        val outside = Files.createDirectory(root.resolve("other"))
        Files.createSymbolicLink(root.resolve("rabbitmq"), outside)
        assertThrows(RpcError::class.java) { writeRmqFile(root, MessageText("Order", "hello")) }
        assertFalse(Files.exists(outside.resolve("messages")))
    }
}
