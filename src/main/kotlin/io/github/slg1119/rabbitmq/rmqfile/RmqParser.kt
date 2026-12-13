package io.github.slg1119.rabbitmq.rmqfile

/**
 * .rmq format: optional ### title, then PUBLISH <exchange> <routingKey>.
 * The exchange "" or (default) denotes the default exchange; the routing key may be empty.
 * name: value headers follow until the first blank line, then the body runs until
 * a line starting with ### or EOF. # and // are comments outside the body.
 * vhost and repeat (1–100) are request options; known AMQP properties are separate from headers.
 * content_encoding: base64 sends the body using the Management API's base64 transport.
 */
data class RmqRequest(
    val title: String?,
    val line: Int,
    val exchange: String,
    val routingKey: String,
    val vhost: String?,
    val properties: Map<String, String>,
    val headers: Map<String, String>,
    val body: String,
    val repeat: Int,
)

class RmqParseException(val line: Int, message: String) :
    IllegalArgumentException("Line $line: $message")

object RmqParser {
    internal val propertyNames = setOf(
        "content_type", "content_encoding", "delivery_mode", "priority",
        "correlation_id", "reply_to", "expiration", "message_id",
        "timestamp", "type", "user_id", "app_id",
    )
    private val publish = Regex("""PUBLISH\s+(\S+)(?:\s+(.*))?""")

    fun parse(text: String): List<RmqRequest> {
        val lines = text.lines()
        val requests = mutableListOf<RmqRequest>()
        var index = 0
        var title: String? = null
        while (index < lines.size) {
            val raw = lines[index]
            val current = raw.trim()
            if (raw.startsWith("###")) {
                title = raw.removePrefix("###").trim().ifEmpty { null }
                index++
                continue
            }
            if (current.isEmpty() || isComment(current)) {
                index++
                continue
            }
            val line = index + 1
            val match = publish.matchEntire(current)
                ?: throw RmqParseException(line, "Expected PUBLISH <exchange> <routingKey>.")
            val exchange = match.groupValues[1].let {
                if (it == "\"\"" || it == "(default)") "" else it
            }
            val routingKey = match.groupValues[2]
            val properties = linkedMapOf<String, String>()
            val headers = linkedMapOf<String, String>()
            var vhost: String? = null
            var repeat = 1
            index++
            while (index < lines.size && !lines[index].startsWith("###")) {
                val header = lines[index].trim()
                if (header.isEmpty()) break
                if (isComment(header)) {
                    index++
                    continue
                }
                val colon = header.indexOf(':')
                if (colon <= 0) throw RmqParseException(index + 1, "Expected a header in name: value format.")
                val name = header.substring(0, colon).trim()
                val value = header.substring(colon + 1).trim()
                when (name) {
                    "vhost" -> vhost = value
                    "repeat" -> repeat = value.toIntOrNull()?.takeIf { it in 1..100 }
                        ?: throw RmqParseException(index + 1, "Repeat must be an integer from 1 to 100.")
                    "content_encoding" -> {
                        if (value != "base64") throw RmqParseException(index + 1, "content_encoding must be base64.")
                        properties[name] = value
                    }
                    "timestamp", "user_id" ->
                        throw RmqParseException(index + 1, "$name is not supported yet.")
                    "delivery_mode" -> {
                        if (value !in setOf("1", "2")) throw RmqParseException(index + 1, "delivery_mode must be 1 or 2.")
                        properties[name] = value
                    }
                    in propertyNames -> properties[name] = value
                    else -> headers[name] = value
                }
                index++
            }
            val body = mutableListOf<String>()
            if (index < lines.size && lines[index].isBlank()) {
                index++
                while (index < lines.size && !lines[index].startsWith("###")) {
                    body.add(lines[index++])
                }
            }
            requests.add(RmqRequest(title, line, exchange, routingKey, vhost, properties, headers,
                body.joinToString("\n").trimEnd('\n'), repeat))
            title = null
        }
        return requests
    }

    private fun isComment(line: String) = line.startsWith("#") || line.startsWith("//")
}
