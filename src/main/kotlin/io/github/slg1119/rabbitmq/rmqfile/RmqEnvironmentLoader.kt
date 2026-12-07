package io.github.slg1119.rabbitmq.rmqfile

import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path

object RmqEnvironmentLoader {
    const val SHARED = "rmq-env.json"
    const val PRIVATE = "rmq-env.private.json"

    data class Result(val environments: Map<String, Map<String, String>>, val error: String? = null)

    fun load(root: Path?): Result {
        if (root == null) return Result(emptyMap())
        return try {
            val shared = read(root, SHARED)
            val privateOverlay = read(root, PRIVATE)
            Result((shared.keys + privateOverlay.keys).associateWith {
                shared[it].orEmpty() + privateOverlay[it].orEmpty()
            })
        } catch (e: IllegalArgumentException) {
            Result(emptyMap(), e.message)
        }
    }

    private fun read(root: Path, name: String): Map<String, Map<String, String>> {
        val text = try {
            Files.readString(root.resolve(name))
        } catch (_: NoSuchFileException) {
            return emptyMap()
        } catch (_: Exception) {
            throw IllegalArgumentException("Could not read $name.")
        }
        return try {
            RmqVariables.environments(text, null)
        } catch (_: IllegalArgumentException) {
            throw IllegalArgumentException("$name contains an invalid environment definition.")
        }
    }
}
