package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.psi.TokenType
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class RmqLexerTest {
    @Test fun tokenSequence() {
        val text = "### Order\n# comment\n// second\nPUBLISH orders order.created\nx-trace-id: {{traceId}}\n\n{\"id\":\"{{id}}\"}\n### Retry"
        val lexer = RmqLexer()
        lexer.start(text)
        val actual = mutableListOf<String>()
        while (lexer.tokenType != null) {
            if (lexer.tokenType != TokenType.WHITE_SPACE) {
                actual.add("${lexer.tokenType}:${text.substring(lexer.tokenStart, lexer.tokenEnd)}")
            }
            lexer.advance()
        }
        assertEquals(listOf(
            "TITLE:### Order", "COMMENT:# comment", "COMMENT:// second",
            "PUBLISH:PUBLISH", "EXCHANGE:orders", "ROUTING_KEY:order.created",
            "HEADER:x-trace-id", "TEXT:: ", "VARIABLE:{{traceId}}",
            "TEXT:{\"id\":\"", "VARIABLE:{{id}}", "TEXT:\"}", "TITLE:### Retry",
        ), actual)
    }
}
