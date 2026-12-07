package io.github.slg1119.rabbitmq.core

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*

@Serializable
data class Config(
    val url: String = "http://localhost:15672",
    val username: String = "guest",
    val vhost: String = "",
    val queueFilter: String = "",
    val dlqPattern: String = "(\\.dlq|\\.dead|[-_.]dlx|[-_]dlq)$",
    val pollSeconds: Int = 5,
    val metric: String = "messages",
    val warnAt: Int = 1000,
    val dangerAt: Int = 10000,
    val warnOnDlq: Boolean = true,
    val warnOnStalled: Boolean = false,
    val notifyLevel: Boolean = true,
    val notifyDlq: Boolean = true,
    val notifyWatch: Boolean = true,
    val amqpPort: Int? = null
)
val DEFAULT_CONFIG = Config()
fun parseSettings(settings: JsonObject): Config {
    val defaults = RmqJson.encodeToJsonElement(Config.serializer(), DEFAULT_CONFIG).jsonObject
    val fields = defaults.mapValues { (key, default) ->
        val value = settings[key] as? JsonPrimitive ?: return@mapValues default
        when {
            key == "metric" -> if (value.isString && value.content in setOf("messages", "ready", "unacked")) value else default
            default.jsonPrimitive.isString -> if (value.isString) value else default
            value.isString -> default
            default.jsonPrimitive.booleanOrNull != null -> if (value.booleanOrNull != null) value else default
            else -> {
                val n = value.doubleOrNull
                if (n == null || !n.isFinite() || n % 1.0 != 0.0) default
                else if (key == "pollSeconds") JsonPrimitive(n.coerceIn(2.0, 300.0).toInt())
                else if (n >= 0 && n <= Int.MAX_VALUE) JsonPrimitive(n.toInt()) else default
            }
        }
    }
    val amqpPort = (settings["amqpPort"] as? JsonPrimitive)?.takeIf { !it.isString }?.intOrNull?.takeIf { it in 1..65535 }
    return RmqJson.decodeFromJsonElement(Config.serializer(), JsonObject(fields)).copy(amqpPort = amqpPort)
}
