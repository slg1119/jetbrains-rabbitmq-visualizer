package io.github.slg1119.rabbitmq.handlers

import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.client.GetMessagesOptions
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.clusterView
import io.github.slg1119.rabbitmq.domain.summarizeDeaths
import io.github.slg1119.rabbitmq.domain.deathPreviews
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.serialization.json.*

const val DEFAULT_DLQ_SUMMARY_COUNT = 50
const val MAX_DLQ_SUMMARY_COUNT = 200

object ClusterHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        service.registry.handle("rmq.cluster") { readCluster(service) }
        service.registry.handle("rmq.links") { readLinks(service, it) }
        service.registry.handle("rmq.dlqSummary") { raw ->
            val input = raw as? JsonObject
            fun string(key: String) = (input?.get(key) as? JsonPrimitive)?.takeIf { it.isString }?.content
            val vhost = string("vhost")
            val queue = string("queue")
            if (vhost == null || queue.isNullOrBlank()) throw failure("invalid_params", "vhost and a non-empty queue are required.")
            val count = (input?.get("count") as? JsonPrimitive)?.takeUnless { it.isString }?.doubleOrNull
                ?.takeIf { it.isFinite() }?.toInt()?.coerceIn(1, MAX_DLQ_SUMMARY_COUNT) ?: DEFAULT_DLQ_SUMMARY_COUNT
            readDlqSummary(service, vhost, queue, count, previews = true)
        }
    }
}
suspend fun readCluster(service: RabbitService): JsonObject = coroutineScope {
    val c = service.connection()
    requireCapability(c.provider, { it.cluster }, "Cluster")
    val nodes = async { service.client.listClusterNodes(c.config, c.password) }
    val queues = async { service.client.listClusterQueues(c.config, c.password) }
    clusterView(nodes.await(), queues.await())
}
suspend fun readDlqSummary(service: RabbitService, vhost: String, queue: String, count: Int = DEFAULT_DLQ_SUMMARY_COUNT, previews: Boolean = false): JsonObject =
    service.mutate("Summarize dead-letter messages") { c ->
        requireCapability(c.provider, { it.cluster }, "Cluster")
        // Bounded payload previews share the same requeued sample.
        val raw = service.client.getMessages(c.config, c.password, vhost, queue, count, true,
            GetMessagesOptions(max = MAX_DLQ_SUMMARY_COUNT, truncate = if (previews) 180 else 1))
        val messages = raw.mapNotNull { (it as? JsonObject)?.let(::toPeek) }
        val summary = summarizeDeaths(messages)
        if (previews) JsonObject(summary + deathPreviews(messages)) else summary
    }
