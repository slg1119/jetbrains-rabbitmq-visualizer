package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.core.*
import kotlinx.serialization.json.*

data class Connection(val config: Config, val password: String, val readOnly: Boolean)
interface ConnectionSource { suspend fun connection(): Connection }
class SettingsConnectionSource(private val host: Host) : ConnectionSource {
    override suspend fun connection(): Connection {
        val settings = host.settings.all()
        val config = parseSettings(settings)
        return Connection(config, host.secrets.get("password") ?: if(config.username == "guest") "guest" else "", settings["readOnly"] == JsonPrimitive(true))
    }
}
