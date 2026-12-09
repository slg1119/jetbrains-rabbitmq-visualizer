package io.github.slg1119.rabbitmq.broker

import io.github.slg1119.rabbitmq.client.DeclareQueueInput
import io.github.slg1119.rabbitmq.client.DeleteQueueOptions
import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.domain.consoleObject
import io.github.slg1119.rabbitmq.domain.queueDetail
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.serialization.json.*

class RabbitProvider(
    private val client: ManagementClient,
    private val config: Config,
    private val password: String,
) : BrokerProvider {
    override val kind = RABBITMQ
    override val capabilities = RABBIT_CAPABILITIES

    override suspend fun fetchRaw() = client.fetchRaw(config, password)

    override suspend fun queueDetail(vhost: String, name: String): JsonObject = coroutineScope {
        val row = async { client.getQueue(config, password, vhost, name) }
        val bindings = async { client.listQueueBindings(config, password, vhost, name) }
        val detail = queueDetail(consoleObject(row.await()), bindings.await())
        val hasSource = (detail["bindings"] as? JsonArray).orEmpty().any {
            !(consoleObject(it)["source"] as? JsonPrimitive)?.content.isNullOrEmpty()
        }
        val types = if (hasSource) {
            try { client.listExchanges(config, password) }
            catch (e: CancellationException) { throw e }
            catch (_: Exception) { emptyList() }
        } else emptyList()
        val sourceTypes = buildJsonObject {
            for (exchange in types) {
                val fields = consoleObject(exchange)
                if ((fields["vhost"] as? JsonPrimitive)?.content == vhost) {
                    put((fields["name"] as? JsonPrimitive)?.content.orEmpty(), (fields["type"] as? JsonPrimitive)?.content.orEmpty())
                }
            }
        }
        JsonObject(detail + ("sourceTypes" to sourceTypes))
    }

    override suspend fun publish(input: BrokerPublishInput) = with(input.input) {
        val raw = input.rawProperties
        if (raw == null) client.publish(config, password, input.input)
        else client.publishRaw(config, password, vhost, exchange.orEmpty(), routingKey, raw, payload, payloadEncoding ?: "string")
    }

    override suspend fun getMessages(vhost: String, queue: String, count: Int, requeue: Boolean, force: Boolean) =
        client.getMessages(config, password, vhost, queue, count, requeue)

    override suspend fun purgeQueue(vhost: String, queue: String) = client.purgeQueue(config, password, vhost, queue)

    override suspend fun deleteQueue(vhost: String, queue: String, opts: DeleteQueueOptions) =
        client.deleteQueue(config, password, vhost, queue, opts)

    override suspend fun declareQueue(vhost: String, name: String, opts: QueueOptions) =
        client.declareQueue(config, password, vhost, name, DeclareQueueInput(opts.durable, opts.autoDelete, opts.arguments))
}
