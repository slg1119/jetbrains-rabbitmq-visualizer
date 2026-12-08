package io.github.slg1119.rabbitmq.ide

import java.util.Locale

data class BrokerSearchItem(val target: BrokerTarget, val messages: Long? = null, val type: String? = null, val priority: Int = 0)

fun searchBroker(catalog: HintCatalog, pattern: String, checkCancelled: () -> Unit = {}): List<BrokerSearchItem> {
    val query = pattern.lowercase(Locale.ROOT)
    val items = sequence {
        for (queue in catalog.queues.values.asSequence().flatten()) {
            checkCancelled()
            yield(BrokerSearchItem(BrokerTarget(BrokerKind.QUEUE, queue.vhost, queue.name), queue.ready + queue.unacked))
        }
        for (exchange in catalog.exchanges.values.asSequence().flatten()) {
            checkCancelled()
            yield(BrokerSearchItem(BrokerTarget(BrokerKind.EXCHANGE, exchange.vhost, exchange.name), type = exchange.type))
        }
    }
    val order = compareBy<BrokerSearchItem> { it.target.kind }.thenBy { it.target.name.lowercase(Locale.ROOT) }
        .thenBy { it.target.name }.thenBy { it.target.vhost }
    if (query.isEmpty()) return items.filter { it.messages != null }
        .sortedWith(compareByDescending<BrokerSearchItem> { it.messages }.then(order)).take(30).toList()
    fun rank(name: String): Int? {
        val lower = name.lowercase(Locale.ROOT)
        if (lower == query) return 0
        if (lower.startsWith(query)) return 1
        if (query in lower) return 2
        var index = 0
        for (char in lower) if (char == query[index] && ++index == query.length) return 3
        return null
    }
    return items.mapNotNull { item -> rank(item.target.name)?.let { it to item } }
        .sortedWith(compareBy<Pair<Int, BrokerSearchItem>> { it.first }.thenComparator { a, b -> order.compare(a.second, b.second) })
        .take(50).mapIndexed { index, pair -> pair.second.copy(priority = 50 - index) }.toList()
}
