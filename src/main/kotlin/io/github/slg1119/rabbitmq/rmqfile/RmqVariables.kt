package io.github.slg1119.rabbitmq.rmqfile

import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.time.Instant
import java.util.UUID
import kotlin.random.Random

object RmqVariables {
    private val variable = Regex("""\{\{([^{}]+)}}""")

    /** Resolve a text fragment; firstLine is its one-based location in the file. */
    fun resolve(text: String, environment: Map<String, String>, firstLine: Int = 1): String =
        variable.replace(text) { match ->
            val name = match.groupValues[1]
            when (name) {
                "\$uuid" -> UUID.randomUUID().toString()
                "\$timestamp" -> Instant.now().epochSecond.toString()
                "\$isoTimestamp" -> Instant.now().toString()
                "\$randomInt" -> Random.nextInt(0, 1000).toString()
                else -> environment[name] ?: throw RmqParseException(
                    firstLine + text.take(match.range.first).count { it == '\n' },
                    "Unknown variable {{$name}}.",
                )
            }
        }

    /** Private values override shared values within each named environment. */
    fun environments(shared: String?, privateOverlay: String?): Map<String, Map<String, String>> {
        val base = readEnvironments(shared)
        val overlay = readEnvironments(privateOverlay)
        return (base.keys + overlay.keys).associateWith { name ->
            base[name].orEmpty() + overlay[name].orEmpty()
        }
    }

    private fun readEnvironments(text: String?): Map<String, Map<String, String>> {
        if (text == null) return emptyMap()
        val parsed = try {
            Json.parseToJsonElement(text)
        } catch (_: SerializationException) {
            throw IllegalArgumentException("Environment file contains invalid JSON.")
        }
        val root = parsed as? JsonObject
            ?: throw IllegalArgumentException("Environment file must contain an object.")
        return root.mapValues { (_, element) ->
            val values = element as? JsonObject
                ?: throw IllegalArgumentException("Each environment must contain an object.")
            values.mapValues { (_, value) ->
                val primitive = value as? JsonPrimitive
                    ?: throw IllegalArgumentException("Environment values must be strings.")
                require(primitive.isString) { "Environment values must be strings." }
                primitive.content
            }
        }
    }
}
