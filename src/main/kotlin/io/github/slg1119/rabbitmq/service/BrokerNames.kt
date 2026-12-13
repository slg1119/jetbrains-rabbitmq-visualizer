package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.domain.RawQueue
import io.github.slg1119.rabbitmq.domain.SnapshotProfile
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.*

internal data class ExchangeName(val vhost: String, val name: String, val type: String)

/** One successful RabbitMQ poll. Keep names from before the panel's MAX_QUEUES cut-off.
 * Null means incomplete coverage, distinct from a successful empty list. */
internal data class BrokerNames(
    val profile: SnapshotProfile,
    val queueFilter: String,
    val queues: Set<String>?,
    val exchanges: Set<ExchangeName>?,
) {
    private val filter = if (queueFilter.isBlank()) null else
        runCatching { Regex(queueFilter, RegexOption.IGNORE_CASE) }.getOrNull()
    private val exchangeNames = exchanges?.filter { covers(it.vhost) }?.mapTo(hashSetOf()) { it.name }
    val vhost get() = profile.vhost.ifEmpty { "/" }

    // With no configured vhost a reference may be to any visible vhost.
    private fun covers(host: String) = profile.vhost.isEmpty() || profile.vhost == host
    fun missingQueue(name: String) = queues != null && name !in queues &&
        (queueFilter.isBlank() || filter?.containsMatchIn(name) == true)
    fun missingExchange(name: String) = exchangeNames != null && name !in exchangeNames

    companion object {
        fun from(profile: SnapshotProfile, config: Config, queues: List<RawQueue>, exchanges: Set<ExchangeName>?): BrokerNames {
            val names = if (queues.any { it.name == null }) null else queues.asSequence()
                .filter { config.vhost.isEmpty() || (it.vhost ?: "/") == config.vhost }
                .mapNotNull { it.name }.toSet()
            return BrokerNames(profile, config.queueFilter, names, exchanges)
        }
    }
}

/** Shared by all open projects, inlays and inspections. An exchange failure must not fail the queue poll. */
internal suspend fun ManagementClient.exchangeNames(connection: ProfileConnection): Set<ExchangeName>? {
    return try {
        val rows = api(connection.config, connection.password, "GET", "/api/exchanges?columns=name,vhost,type")
            as? JsonArray ?: return null
        buildSet {
            for (row in rows) {
                val fields = row as? JsonObject ?: return null
                fun string(key: String) = (fields[key] as? JsonPrimitive)?.takeIf { it.isString }?.content
                val name = string("name") ?: return null
                if (name.isEmpty() || name.startsWith("amq.")) continue
                add(ExchangeName(string("vhost") ?: return null, name, string("type").orEmpty()))
            }
        }
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        null
    }
}
