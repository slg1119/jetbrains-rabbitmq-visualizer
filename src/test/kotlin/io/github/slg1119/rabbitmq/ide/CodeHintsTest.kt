package io.github.slg1119.rabbitmq.ide

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class CodeHintsTest {
    private val names = setOf("orders.created", "email.send")

    @Test fun `escaped quote does not close the literal`() {
        val text = """ "prefix\"orders.created" "orders.created" """.trim()
        val start = text.lastIndexOf("\"orders.created\"")
        assertEquals(listOf(Match(start, text.length, "orders.created")), findMatches(text, names))
    }

    @Test fun `partial names do not match`() {
        assertEquals(emptyList<Match>(), findMatches("\"orders.created.dlq\"", names))
    }

    @Test fun `empty and short names do not match`() {
        assertEquals(emptyList<Match>(), findMatches("\"\" '' `` 'ab'", setOf("", "ab")))
    }

    @Test fun `several literals on one line include their quotes`() {
        val text = "\"orders.created\" 'email.send' `orders.created`"
        assertEquals(listOf(Match(0, 16, "orders.created"), Match(17, 29, "email.send"), Match(30, 46, "orders.created")), findMatches(text, names))
    }

    @Test fun `unterminated literal at end is ignored`() {
        assertEquals(listOf(Match(0, 12, "email.send")), findMatches("'email.send' \"orders.created", names))
    }

    private val queue = QueueInfo("/", "orders.created", 898, 12, 6, 14.0, 13.2, false)

    @Test fun `queue label includes counts and rates`() {
        assertEquals(HintLabel("● 898 · 14/s in", HintTone.NORMAL,
            "orders.created (vhost /)\nReady 898 · Unacked 12\nConsumers 6\nIn 14/s · Out 13.2/s"),
            queueLabel(listOf(queue), null))
    }

    @Test fun `large counts are compact and rates rounded`() {
        assertEquals("● 1.2k · 14.3/s in", queueLabel(listOf(queue.copy(ready = 1200, publishRate = 14.32)), null).text)
        assertEquals("● 3.4M · 14/s in", queueLabel(listOf(queue.copy(ready = 3400000)), null).text)
    }

    @Test fun `preferred vhost selects one queue`() {
        val other = queue.copy(vhost = "/shop", ready = 20, publishRate = 2.0)
        assertEquals(queueLabel(listOf(other), null), queueLabel(listOf(queue, other), "/shop"))
    }

    @Test fun `unselected vhosts sum and mark totals`() {
        val other = queue.copy(vhost = "/shop", ready = 20, publishRate = 2.0)
        val label = queueLabel(listOf(queue, other), "/unknown")
        assertEquals("● 918 · 16/s in*", label.text)
        assertEquals("orders.created (vhosts /, /shop)\nReady 918 · Unacked 24\nConsumers 12\nIn 16/s · Out 26.4/s", label.tooltip)
    }

    @Test fun `dlq with ready messages warns`() {
        assertEquals(HintTone.WARNING, queueLabel(listOf(queue.copy(isDlq = true)), null).tone)
        assertEquals(HintTone.NORMAL, queueLabel(listOf(queue.copy(isDlq = true, ready = 0)), null).tone)
    }

    @Test fun `ready messages without consumers warn`() {
        assertEquals(HintTone.WARNING, queueLabel(listOf(queue.copy(consumers = 0)), null).tone)
        assertEquals(HintTone.NORMAL, queueLabel(listOf(queue.copy(consumers = 0, ready = 0)), null).tone)
    }

    @Test fun `exchange label shows type and vhost`() {
        val exchange = ExchangeInfo("/", "orders", "topic")
        assertEquals(HintLabel("⇄ topic", HintTone.NORMAL, "orders (topic exchange, vhost /)"),
            exchangeLabel(listOf(exchange), null))
        val other = exchange.copy(vhost = "/shop", type = "direct")
        assertEquals("⇄ direct", exchangeLabel(listOf(exchange, other), "/shop").text)
        assertEquals("⇄ topic/direct*", exchangeLabel(listOf(exchange, other), null).text)
    }
}
