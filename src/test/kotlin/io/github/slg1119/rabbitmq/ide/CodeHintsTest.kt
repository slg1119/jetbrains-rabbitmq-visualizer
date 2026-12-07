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
}
