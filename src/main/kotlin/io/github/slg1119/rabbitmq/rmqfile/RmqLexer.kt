package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.lexer.LexerBase
import com.intellij.psi.TokenType
import com.intellij.psi.tree.IElementType

object RmqTokens {
    val TITLE = IElementType("TITLE", RmqLanguage)
    val COMMENT = IElementType("COMMENT", RmqLanguage)
    val PUBLISH = IElementType("PUBLISH", RmqLanguage)
    val EXCHANGE = IElementType("EXCHANGE", RmqLanguage)
    val ROUTING_KEY = IElementType("ROUTING_KEY", RmqLanguage)
    val HEADER = IElementType("HEADER", RmqLanguage)
    val VARIABLE = IElementType("VARIABLE", RmqLanguage)
    val TEXT = IElementType("TEXT", RmqLanguage)
}

/** A line-oriented lexer; reconstructs the section at restart offsets from the document prefix. */
class RmqLexer : LexerBase() {
    private data class Token(val type: IElementType, val start: Int, val end: Int)
    private enum class Section { REQUEST, HEADERS, BODY }

    private var buffer: CharSequence = ""
    private var end = 0
    private var tokens = emptyList<Token>()
    private var cursor = 0

    override fun start(buffer: CharSequence, startOffset: Int, endOffset: Int, initialState: Int) {
        this.buffer = buffer
        end = endOffset
        val result = mutableListOf<Token>()
        fun emit(type: IElementType, start: Int, end: Int) {
            if (start < end && end > startOffset) result.add(Token(type, maxOf(start, startOffset), end))
        }
        fun variables(type: IElementType, start: Int, stop: Int) {
            var position = start
            for (match in VARIABLE.findAll(buffer.subSequence(start, stop))) {
                val left = start + match.range.first
                val right = start + match.range.last + 1
                emit(type, position, left)
                emit(RmqTokens.VARIABLE, left, right)
                position = right
            }
            emit(type, position, stop)
        }
        var section = Section.REQUEST
        var offset = 0
        while (offset < endOffset) {
            var lineEnd = offset
            while (lineEnd < endOffset && buffer[lineEnd] != '\r' && buffer[lineEnd] != '\n') lineEnd++
            val line = buffer.subSequence(offset, lineEnd).toString()
            val content = line.indexOfFirst { !it.isWhitespace() }.let { if (it == -1) line.length else it }
            val trimmed = line.substring(content)
            when {
                line.startsWith("###") -> {
                    emit(RmqTokens.TITLE, offset, lineEnd)
                    section = Section.REQUEST
                }
                section == Section.BODY -> variables(RmqTokens.TEXT, offset, lineEnd)
                trimmed.isEmpty() -> {
                    emit(TokenType.WHITE_SPACE, offset, lineEnd)
                    if (section == Section.HEADERS) section = Section.BODY
                }
                trimmed.startsWith("#") || trimmed.startsWith("//") -> {
                    emit(TokenType.WHITE_SPACE, offset, offset + content)
                    emit(RmqTokens.COMMENT, offset + content, lineEnd)
                }
                section == Section.REQUEST && PUBLISH.containsMatchIn(trimmed) -> {
                    val keywordEnd = offset + content + 7
                    emit(TokenType.WHITE_SPACE, offset, offset + content)
                    emit(RmqTokens.PUBLISH, offset + content, keywordEnd)
                    var at = keywordEnd
                    val exchangeStart = at
                    while (at < lineEnd && buffer[at].isWhitespace()) at++
                    emit(TokenType.WHITE_SPACE, exchangeStart, at)
                    val exchange = at
                    while (at < lineEnd && !buffer[at].isWhitespace()) at++
                    variables(RmqTokens.EXCHANGE, exchange, at)
                    val space = at
                    while (at < lineEnd && buffer[at].isWhitespace()) at++
                    emit(TokenType.WHITE_SPACE, space, at)
                    variables(RmqTokens.ROUTING_KEY, at, lineEnd)
                    section = Section.HEADERS
                }
                section == Section.HEADERS && ':' in trimmed -> {
                    val colon = offset + content + trimmed.indexOf(':')
                    emit(TokenType.WHITE_SPACE, offset, offset + content)
                    emit(RmqTokens.HEADER, offset + content, colon)
                    variables(RmqTokens.TEXT, colon, lineEnd)
                }
                else -> variables(RmqTokens.TEXT, offset, lineEnd)
            }
            var next = lineEnd
            if (next < endOffset && buffer[next] == '\r') next++
            if (next < endOffset && buffer[next] == '\n') next++
            emit(TokenType.WHITE_SPACE, lineEnd, next)
            offset = next
        }
        tokens = result
        cursor = 0
    }

    override fun getState() = 0
    override fun getTokenType() = tokens.getOrNull(cursor)?.type
    override fun getTokenStart() = tokens.getOrNull(cursor)?.start ?: end
    override fun getTokenEnd() = tokens.getOrNull(cursor)?.end ?: end
    override fun advance() { if (cursor < tokens.size) cursor++ }
    override fun getBufferSequence() = buffer
    override fun getBufferEnd() = end

    companion object {
        private val PUBLISH = Regex("^PUBLISH(?:\\s|$)")
        private val VARIABLE = Regex("""\{\{[^{}]+}}""")
    }
}
