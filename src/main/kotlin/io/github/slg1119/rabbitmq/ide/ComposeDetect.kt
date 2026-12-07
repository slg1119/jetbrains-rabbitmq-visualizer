package io.github.slg1119.rabbitmq.ide

/** A Compose RabbitMQ service. Password values are intentionally omitted from toString(). */
class ComposeRabbitService(
    val name: String,
    val line: Int,
    val managementPort: Int?,
    val amqpPort: Int?,
    val username: String?,
    val password: String?,
    val vhost: String?,
    val managementEnabled: Boolean,
) {
    override fun toString() = "ComposeRabbitService($name, line=$line)"
}

object ComposeDetect {
    val FILE_NAMES = listOf("docker-compose.yml", "docker-compose.yaml", "compose.yml", "compose.yaml")

    private data class Line(val indent: Int, val text: String, val number: Int)

    /** Small reader for the Compose services/image/ports/environment subset, no YAML object construction. */
    fun parse(text: String): List<ComposeRabbitService> {
        val lines = text.lines().mapIndexedNotNull { index, raw ->
            val content = uncomment(raw).trimEnd()
            if (content.isBlank()) null else Line(content.indexOfFirst { !it.isWhitespace() }, content.trimStart(), index + 1)
        }
        val services = lines.indexOfFirst { it.indent == 0 && it.text == "services:" }
        if (services < 0) return emptyList()
        val body = lines.drop(services + 1).takeWhile { it.indent > lines[services].indent }
        val serviceIndent = body.minOfOrNull { it.indent } ?: return emptyList()
        val serviceStarts = body.indices.filter { body[it].indent == serviceIndent && body[it].text.endsWith(':') }
        return serviceStarts.mapIndexedNotNull { index, start ->
            val service = body[start]
            val block = body.subList(start + 1, serviceStarts.getOrElse(index + 1) { body.size })
            readService(service, block)
        }
    }

    private fun readService(service: Line, block: List<Line>): ComposeRabbitService? {
        val fieldIndent = block.minOfOrNull { it.indent } ?: return null
        val fields = block.indices.filter { block[it].indent == fieldIndent && !block[it].text.startsWith("-") }
        var image: String? = null
        val env = mutableMapOf<String, String?>()
        val ports = mutableMapOf<Int, Int>()
        for ((index, start) in fields.withIndex()) {
            val line = block[start]
            val key = line.text.substringBefore(':')
            val value = line.text.substringAfter(':', "").trim()
            val children = block.subList(start + 1, fields.getOrElse(index + 1) { block.size })
            when (key) {
                "image" -> image = scalar(value)
                "environment" -> {
                    for (child in children) {
                        val item = child.text
                        if (item.startsWith("- ")) {
                            val assignment = unquote(item.removePrefix("- ").trim())
                            val name = assignment.substringBefore('=')
                            if ('=' in assignment) env[name] = scalar(assignment.substringAfter('='))
                        } else if (':' in item) {
                            env[unquote(item.substringBefore(':').trim())] = scalar(item.substringAfter(':').trim())
                        }
                    }
                }
                "ports" -> readPorts(children, ports)
            }
        }
        val chosenImage = image ?: return null
        if (!chosenImage.startsWith("rabbitmq")) return null
        return ComposeRabbitService(
            name = unquote(service.text.removeSuffix(":").trim()),
            line = service.number,
            managementPort = ports[15672],
            amqpPort = ports[5672],
            username = env["RABBITMQ_DEFAULT_USER"],
            password = env["RABBITMQ_DEFAULT_PASS"],
            vhost = env["RABBITMQ_DEFAULT_VHOST"],
            managementEnabled = chosenImage.contains("-management"),
        )
    }

    private fun readPorts(lines: List<Line>, ports: MutableMap<Int, Int>) {
        var target: Int? = null
        var published: Int? = null
        var protocol: String? = null
        fun finish() {
            val t = target
            val p = published
            if (t != null && p != null && (protocol == null || protocol == "tcp")) ports.putIfAbsent(t, p)
            target = null
            published = null
            protocol = null
        }
        for (line in lines) {
            val item = line.text
            if (item.startsWith("- ")) {
                finish()
                val value = item.removePrefix("- ").trim()
                if (Regex("^(target|published|protocol|host_ip|mode|name|app_protocol):").containsMatchIn(value)) {
                    when (value.substringBefore(':')) {
                        "target" -> target = port(value.substringAfter(':'))
                        "published" -> published = port(value.substringAfter(':'))
                        "protocol" -> protocol = scalar(value.substringAfter(':'))
                    }
                } else {
                    val resolved = scalar(value) ?: continue
                    if (resolved.endsWith("/udp")) continue
                    val pieces = resolved.substringBefore('/').split(':')
                    if (pieces.size >= 2) {
                        val t = port(pieces.last())
                        val p = port(pieces[pieces.lastIndex - 1])
                        if (t != null && p != null) ports.putIfAbsent(t, p)
                    }
                }
            } else {
                when (item.substringBefore(':')) {
                    "target" -> target = port(item.substringAfter(':', ""))
                    "published" -> published = port(item.substringAfter(':', ""))
                    "protocol" -> protocol = scalar(item.substringAfter(':', ""))
                }
            }
        }
        finish()
    }

    private fun port(value: String): Int? = scalar(value)?.toIntOrNull()?.takeIf { it in 1..65535 }

    private fun uncomment(raw: String): String {
        var quote: Char? = null
        var escaped = false
        for ((i, ch) in raw.withIndex()) {
            if (escaped) { escaped = false; continue }
            if (quote == '"' && ch == '\\') { escaped = true; continue }
            if (quote != null) {
                if (ch == quote) quote = null
            } else if (ch == '\'' || ch == '"') {
                quote = ch
            } else if (ch == '#' && (i == 0 || raw[i - 1].isWhitespace())) {
                return raw.substring(0, i)
            }
        }
        return raw
    }

    private fun unquote(value: String): String {
        if (value.length < 2) return value
        return when {
            value.first() == '\'' && value.last() == '\'' -> value.substring(1, value.lastIndex).replace("''", "'")
            value.first() == '"' && value.last() == '"' -> value.substring(1, value.lastIndex)
            else -> value
        }
    }

    private val substitution = Regex("""\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?}""")
    private fun scalar(value: String): String? {
        val raw = unquote(value.trim())
        if (raw.isEmpty() || raw == "null" || raw == "~") return null
        var unresolved = false
        val resolved = substitution.replace(raw) { match ->
            match.groups[2]?.value ?: run { unresolved = true; "" }
        }
        return resolved.takeUnless { unresolved }
    }
}
