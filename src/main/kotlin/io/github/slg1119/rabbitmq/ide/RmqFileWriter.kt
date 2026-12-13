package io.github.slg1119.rabbitmq.ide

import io.github.slg1119.rabbitmq.bridge.MessageText
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.utf8Bytes
import java.io.IOException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardOpenOption

/** CREATE_NEW also protects concurrent saves and existing symlinks at the target path. */
internal fun writeRmqFile(root: Path, message: MessageText): Path {
    try {
        var directory = root
        for (part in listOf("rabbitmq", "messages")) {
            directory = directory.resolve(part)
            try {
                Files.createDirectory(directory)
            } catch (_: FileAlreadyExistsException) {
                if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS))
                    throw failure("action_failed", "The message directory must be a local project folder.")
            }
        }
        var stem = messageFileName(message.title, "rmq").removeSuffix(".rmq")
        // Leave room for the suffix on filesystems with a 255-byte component limit.
        while (utf8Bytes(stem) > 235) stem = stem.dropLast(Character.charCount(stem.codePointBefore(stem.length)))
        var number = 1
        while (true) {
            val suffix = if (number == 1) "" else " ($number)"
            val file = directory.resolve("$stem$suffix.rmq")
            try {
                return Files.writeString(file, message.content, StandardOpenOption.CREATE_NEW)
            } catch (_: FileAlreadyExistsException) {
                number++
            }
        }
    } catch (_: IOException) {
        throw failure("action_failed", "Could not save the .rmq file in rabbitmq/messages. Check project permissions.")
    }
}
