package io.github.slg1119.rabbitmq.ide

data class Match(val start: Int, val end: Int, val name: String)

/** Finds whole quoted names. Offsets include quotes, with an exclusive end. */
fun findMatches(text: String, names: Set<String>): List<Match> {
    if (names.isEmpty()) return emptyList()
    val matches = mutableListOf<Match>()
    var offset = 0
    while (offset < text.length) {
        val quote = text[offset]
        if (quote != '"' && quote != '\'' && quote != '`') {
            offset++
            continue
        }
        val start = offset++
        while (offset < text.length) {
            when (text[offset]) {
                '\\' -> offset = minOf(offset + 2, text.length)
                quote -> {
                    if (offset - start - 1 >= 3) {
                        val name = text.substring(start + 1, offset)
                        if (name in names) matches.add(Match(start, offset + 1, name))
                    }
                    offset++
                    break
                }
                else -> offset++
            }
        }
    }
    return matches
}

data class QueueInfo(
    val vhost: String,
    val name: String,
    val ready: Long,
    val unacked: Long,
    val consumers: Int,
    val publishRate: Double,
    val deliverRate: Double,
    val isDlq: Boolean,
)

data class ExchangeInfo(val vhost: String, val name: String, val type: String)

enum class HintTone { NORMAL, WARNING }

data class HintLabel(val text: String, val tone: HintTone, val tooltip: String)

private fun decimal(value: Double): String =
    String.format(java.util.Locale.ROOT, "%.1f", value).removeSuffix(".0")

private fun compact(value: Long): String = when {
    value >= 1_000_000_000 -> decimal(value / 1_000_000_000.0) + "B"
    value >= 1_000_000 -> decimal(value / 1_000_000.0) + "M"
    value >= 1_000 -> decimal(value / 1_000.0) + "k"
    else -> value.toString()
}

fun queueLabel(matches: List<QueueInfo>, preferredVhost: String?): HintLabel {
    require(matches.isNotEmpty())
    val queues = matches.firstOrNull { it.vhost == preferredVhost }?.let { listOf(it) } ?: matches
    val ready = queues.sumOf { it.ready }
    val unacked = queues.sumOf { it.unacked }
    val consumers = queues.sumOf { it.consumers }
    val publish = decimal(queues.sumOf { it.publishRate })
    val deliver = decimal(queues.sumOf { it.deliverRate })
    val warning = queues.any { it.ready > 0 && (it.isDlq || it.consumers == 0) }
    val suffix = if (queues.size > 1) "*" else ""
    val vhosts = queues.joinToString(", ") { it.vhost }
    val hostLabel = if (queues.size > 1) "vhosts" else "vhost"
    return HintLabel(
        "● ${compact(ready)} · $publish/s in$suffix",
        if (warning) HintTone.WARNING else HintTone.NORMAL,
        "${queues.first().name} ($hostLabel $vhosts)\nReady $ready · Unacked $unacked\nConsumers $consumers\nIn $publish/s · Out $deliver/s",
    )
}

fun exchangeLabel(matches: List<ExchangeInfo>, preferredVhost: String?): HintLabel {
    require(matches.isNotEmpty())
    val exchanges = matches.firstOrNull { it.vhost == preferredVhost }?.let { listOf(it) } ?: matches
    val types = exchanges.map { it.type }.distinct().joinToString("/")
    val suffix = if (exchanges.size > 1) "*" else ""
    val tooltip = exchanges.joinToString("\n") { "${it.name} (${it.type} exchange, vhost ${it.vhost})" }
    return HintLabel("⇄ $types$suffix", HintTone.NORMAL, tooltip)
}
