package io.github.slg1119.rabbitmq.client

import com.rabbitmq.client.*
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.PeekMessage
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.net.URI
import java.math.BigDecimal
import java.nio.ByteBuffer
import java.util.Base64
import java.util.Date
import java.util.concurrent.Executors
import java.util.concurrent.TimeoutException
import java.util.concurrent.ExecutionException
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import javax.net.ssl.SSLContext

const val MAX_STREAM_OFFSET = 9007199254740991L
data class StreamMessage(val message: PeekMessage, val offset: Long?)
data class StreamResult(val messages: List<StreamMessage>, val nextOffset: Long?)

/** A short-lived subscription; tests never need a broker. */
interface StreamSubscription : AutoCloseable {
    fun next(timeoutMs: Long): Delivery?
    fun ack(tag: Long)
}
fun interface StreamConnector {
    fun open(config: Config, password: String, vhost: String, queue: String, offset: Any, count: Int, timeoutMs: Int): StreamSubscription
}

class StreamBrowser(private val connector: StreamConnector = JavaStreamConnector, private val timeoutMs: Long = 5000) {
    suspend fun browse(config: Config, password: String, vhost: String, queue: String, offset: Any, count: Int): StreamResult =
        runInterruptible(Dispatchers.IO) {
            val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
            fun remaining() = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()).coerceAtLeast(0)
            val messages = mutableListOf<StreamMessage>()
            var next = offset as? Long
            // Bound the whole operation, including DNS, handshakes and broker cleanup.
            val executor = Executors.newSingleThreadExecutor { runnable ->
                Thread(runnable, "RabbitMQ stream browse").apply { isDaemon = true }
            }
            val job = executor.submit {
                connector.open(config, password, vhost, queue, offset, count, remaining().coerceAtLeast(1).toInt()).use { sub ->
                    while (messages.size < count && remaining() > 0 && !Thread.currentThread().isInterrupted) {
                        val delivery = sub.next(remaining()) ?: break
                        val item = toStreamMessage(delivery)
                        if (remaining() == 0L || Thread.currentThread().isInterrupted) break
                        sub.ack(delivery.envelope.deliveryTag)
                        synchronized(messages) {
                            if (remaining() > 0) {
                                messages.add(item)
                                next = item.offset?.takeIf { it < MAX_STREAM_OFFSET }?.plus(1)
                            }
                        }
                    }
                }
            }
            try {
                job.get(remaining(), TimeUnit.MILLISECONDS)
            } catch (_: TimeoutException) {
                // Return collected deliveries; cancellation interrupts the wait and closes the subscription.
            } catch (_: ExecutionException) {
                throw failure("action_failed", "AMQP stream browse failed.")
            } finally {
                job.cancel(true)
                executor.shutdownNow()
            }
            synchronized(messages) { StreamResult(messages.toList(), next) }
        }
}

private object JavaStreamConnector : StreamConnector {
    override fun open(config: Config, password: String, vhost: String, queue: String, offset: Any, count: Int, timeoutMs: Int): StreamSubscription {
        val url = URI(config.url)
        val port = config.amqpPort ?: 5672
        val factory = ConnectionFactory().apply {
            host = url.host.removeSurrounding("[", "]")
            this.port = port
            username = config.username
            this.password = password
            virtualHost = vhost.ifEmpty { "/" }
            connectionTimeout = timeoutMs
            handshakeTimeout = timeoutMs
            channelRpcTimeout = timeoutMs
            isAutomaticRecoveryEnabled = false
            shutdownTimeout = 250
            exceptionHandler = QuietExceptionHandler
            if (url.scheme.equals("https", true) && port == 5671) {
                useSslProtocol(SSLContext.getDefault())
                enableHostnameVerification()
            }
        }
        val connection = factory.newConnection()
        try {
            val channel = connection.createChannel()
            try {
                val inbox = LinkedBlockingQueue<Any>()
                val stopped = Any()
                channel.addShutdownListener { inbox.offer(stopped) }
                channel.basicQos(count)
                val tag = channel.basicConsume(queue, false, mapOf("x-stream-offset" to offset),
                    DeliverCallback { _, delivery -> inbox.offer(delivery) },
                    CancelCallback { inbox.offer(stopped) })
                return object : StreamSubscription {
                    override fun next(timeoutMs: Long): Delivery? {
                        val item = inbox.poll(timeoutMs, TimeUnit.MILLISECONDS)
                        if (item === stopped) error("Subscription closed.")
                        return item as? Delivery
                    }
                    override fun ack(tag: Long) = channel.basicAck(tag, false)
                    override fun close() {
                        runCatching { channel.basicCancel(tag) }
                        runCatching { channel.abort() }
                        runCatching { connection.abort(250) }
                    }
                }
            } catch (e: Exception) { runCatching { channel.abort() }; throw e }
        } catch (e: Exception) { runCatching { connection.abort(250) }; throw e }
    }
}

private fun jsonValue(v: Any?): JsonElement = when (v) {
    null -> JsonNull
    is Boolean -> JsonPrimitive(v)
    is Long -> if (v in -MAX_STREAM_OFFSET..MAX_STREAM_OFFSET) JsonPrimitive(v) else JsonPrimitive(v.toString())
    is Float -> if (v.isFinite()) JsonPrimitive(v) else JsonNull
    is Double -> if (v.isFinite()) JsonPrimitive(v) else JsonNull
    is BigDecimal -> buildJsonObject {
        put("kind", "decimal"); put("scale", v.scale()); put("value", v.unscaledValue())
    }
    is Number -> JsonPrimitive(v)
    is Date -> buildJsonObject { put("kind", "timestamp"); put("value", jsonValue(v.time / 1000)) }
    is Map<*, *> -> JsonObject(v.entries.associate { it.key.toString() to jsonValue(it.value) })
    is List<*> -> JsonArray(v.map(::jsonValue))
    is ByteArray -> buildJsonObject { v.forEachIndexed { index, byte -> put(index.toString(), byte.toInt() and 255) } }
    else -> JsonPrimitive(v.toString())
}

private fun toStreamMessage(d: Delivery): StreamMessage {
    val p = d.properties
    val props = buildJsonObject {
        fun field(key: String, value: Any?) { if (value != null) put(key, jsonValue(value)) }
        field("content_type", p.contentType); field("content_encoding", p.contentEncoding)
        field("headers", p.headers); field("delivery_mode", p.deliveryMode); field("priority", p.priority)
        field("correlation_id", p.correlationId); field("reply_to", p.replyTo); field("expiration", p.expiration)
        field("message_id", p.messageId); field("timestamp", p.timestamp?.time?.div(1000)); field("type", p.type)
        field("user_id", p.userId); field("app_id", p.appId)
    }
    val body = d.body
    val string = runCatching { Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString().removePrefix("\uFEFF") }.getOrNull()
    val offset = (p.headers?.get("x-stream-offset") as? Number)?.let { it.toLong().takeIf { n -> n in 0..MAX_STREAM_OFFSET && it.toDouble() == n.toDouble() } }
    return StreamMessage(PeekMessage(string ?: Base64.getEncoder().encodeToString(body), if (string == null) "base64" else "string",
        body.size.toLong(), d.envelope.isRedeliver, d.envelope.exchange, d.envelope.routingKey, props, 0), offset)
}

// Never pass broker-supplied exception text (which can echo credentials) to the IDE logger.
private object QuietExceptionHandler : ExceptionHandler {
    override fun handleUnexpectedConnectionDriverException(conn: Connection, exception: Throwable) = Unit
    override fun handleReturnListenerException(channel: Channel, exception: Throwable) = Unit
    override fun handleConfirmListenerException(channel: Channel, exception: Throwable) = Unit
    override fun handleBlockedListenerException(conn: Connection, exception: Throwable) = Unit
    override fun handleConsumerException(channel: Channel, exception: Throwable, consumer: Consumer, consumerTag: String, methodName: String) = Unit
    override fun handleConnectionRecoveryException(conn: Connection, exception: Throwable) = Unit
    override fun handleChannelRecoveryException(channel: Channel, exception: Throwable) = Unit
    override fun handleTopologyRecoveryException(conn: Connection, channel: Channel, exception: TopologyRecoveryException) = Unit
}
