package io.github.slg1119.rabbitmq.ide

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class BrokerSearchTest {
    private fun queue(name: String, depth: Long = 1) = QueueInfo("/", name, depth, 0, 0, 0.0, 0.0, false)
    private fun catalog(queues: List<QueueInfo>, exchanges: List<ExchangeInfo> = emptyList()) =
        HintCatalog(queues.groupBy { it.name }, exchanges.groupBy { it.name }, "/")
    @Test fun ranking() {
        val items = searchBroker(catalog(listOf(queue("xAxB"), queue("xAB"), queue("AB-queue"), queue("Ab")),
            listOf(ExchangeInfo("/", "ab", "topic"))), "aB")
        assertEquals(listOf("Ab", "ab", "AB-queue", "xAB", "xAxB"), items.map { it.target.name })
    }
    @Test fun limits() {
        val queues = (1..80).map { queue("q$it", it.toLong()) }
        assertEquals(50, searchBroker(catalog(queues), "q").size)
        assertEquals((80 downTo 51).map { it.toLong() }, searchBroker(catalog(queues), "").map { it.messages })
        assertTrue(searchBroker(HintCatalog.EMPTY, "q").isEmpty())
        assertTrue(searchBroker(HintCatalog.EMPTY, "").isEmpty())
    }
    @Test fun fileName() {
        assertEquals("ab.json", messageFileName("a/\\\nb", "json"))
        assertEquals("message.txt", messageFileName("/\\\n", "txt"))
        assertEquals(204, messageFileName("a".repeat(500), "txt").length)
    }
}
