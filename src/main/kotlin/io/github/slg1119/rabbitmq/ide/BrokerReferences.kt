package io.github.slg1119.rabbitmq.ide

import io.github.slg1119.rabbitmq.ide.BrokerKind.EXCHANGE
import io.github.slg1119.rabbitmq.ide.BrokerKind.QUEUE

data class BrokerReference(val kind: BrokerKind, val match: Match)

private val queueCalls = setOf("consume", "sendToQueue", "checkQueue")
private val exchangeCalls = setOf("publish", "checkExchange")
private val queueDeclarations = setOf("queue_declare", "assertQueue", "QueueDeclare", "Queue")
private val exchangeDeclarations = setOf(
    "exchange_declare", "assertExchange", "ExchangeDeclare", "TopicExchange", "DirectExchange", "FanoutExchange",
)
private val usages = queueCalls + exchangeCalls + setOf(
    "RabbitListener", "convertAndSend", "basic_consume", "basic_publish", "Consume", "Publish",
    "PublishWithContext",
)
private val calls = usages + queueDeclarations + exchangeDeclarations + setOf("durable", "nonDurable")

/** Only literal arguments in broker positions. A declaration anywhere in the file wins, by kind. */
fun brokerReferences(text: String): List<BrokerReference> {
    if ('(' !in text || usages.none { text.contains(it) }) return emptyList()
    val tokens = tokenize(text)
    val uses = mutableListOf<BrokerReference>()
    val declared = mutableSetOf<Pair<BrokerKind, String>>()
    fun use(kind: BrokerKind, literal: Match?) {
        val name = literal?.name ?: return
        if (name.isBlank() || name.length > 255 || kind == EXCHANGE && name.startsWith("amq.")) return
        if (name.any { it in "{+\\$" } || "%s" in name) return
        uses += BrokerReference(kind, literal)
    }

    for ((i, token) in tokens.withIndex()) {
        if (tokens.getOrNull(i + 1)?.text != "(") continue
        val call = token.text
        val member = tokens.getOrNull(i - 1)?.text == "."
        val owner = if (member) tokens.getOrNull(i - 2)?.text else null
        val builderExchange = owner == "ExchangeBuilder" && call.endsWith("Exchange")
        if (call !in calls && !builderExchange) continue
        val args = tokens.arguments(i + 1)
        fun positional(index: Int = 0) = args.getOrNull(index)?.literal()
        fun named(key: String) = args.firstOrNull {
            it.firstOrNull()?.text == key && it.getOrNull(1)?.text == "="
        }?.drop(2)
        when (call) {
            "RabbitListener" -> {
                if (tokens.getOrNull(i - 1)?.text != "@") continue
                val queues = named("queues") ?: continue
                if (queues.firstOrNull()?.text in setOf("[", "{")) {
                    queues.arguments(0).forEach { use(QUEUE, it.literal()) }
                } else use(QUEUE, queues.literal())
            }
            "convertAndSend" -> if (args.size >= 3) use(EXCHANGE, positional())
            "basic_consume" -> use(QUEUE, named("queue")?.literal())
            "basic_publish" -> {
                val exchange = named("exchange")?.literal() ?: continue
                if (exchange.name.isEmpty()) use(QUEUE, named("routing_key")?.literal())
                else use(EXCHANGE, exchange)
            }
            in queueCalls -> use(QUEUE, positional())
            in exchangeCalls -> use(EXCHANGE, positional())
            "Consume" -> if (member) use(QUEUE, positional())
            "Publish" -> if (member) use(EXCHANGE, positional())
            "PublishWithContext" -> if (member) use(EXCHANGE, positional(1))
            in queueDeclarations -> (named("queue")?.literal() ?: positional())?.let { declared += QUEUE to it.name }
            "durable", "nonDurable" -> if (owner == "QueueBuilder") positional()?.let { declared += QUEUE to it.name }
            else -> if (call in exchangeDeclarations || builderExchange) {
                (named("exchange")?.literal() ?: positional())?.let { declared += EXCHANGE to it.name }
            }
        }
    }
    return uses.filterNot { it.kind to it.match.name in declared }
}

private data class Token(val text: String, val start: Int, var span: Int = -1)

private fun List<Token>.literal(): Match? {
    val token = singleOrNull() ?: return null // ignore concatenation, interpolation prefixes and variables
    val s = token.text
    if (s.length < 2 || s[0] !in "\"'`" || s.last() != s[0]) return null
    return Match(token.start, token.start + s.length, s.substring(1, s.lastIndex))
}

/** Split one call or annotation array at its own commas, jumping over nested arguments. */
private fun List<Token>.arguments(open: Int): List<List<Token>> {
    val result = mutableListOf<List<Token>>()
    val end = this[open].span.let { if (it < 0) size else open + it }
    var start = open + 1
    var i = start
    while (i < end) {
        val t = this[i]
        if (t.text == ",") {
            result.add(subList(start, i))
            start = i + 1
        }
        // Stop at an unfinished nested call instead of repeatedly scanning the rest of a file being edited.
        if (t.span < 0 && t.text.length == 1 && t.text[0] in "([{") return result
        i = if (t.span < 0) i + 1 else i + t.span + 1
    }
    if (end > start) result.add(subList(start, end))
    return result
}

private fun tokenize(source: String): List<Token> {
    val tokens = mutableListOf<Token>()
    val stack = ArrayDeque<Int>()
    var i = 0
    while (i < source.length) {
        val start = i
        val c = source[i++]
        when {
            c.isWhitespace() -> continue
            c == '#' || c == '/' && source.getOrNull(i) == '/' -> {
                while (i < source.length && source[i] != '\n') i++
                continue
            }
            c == '/' && source.getOrNull(i) == '*' -> {
                i = source.indexOf("*/", i + 1).let { if (it < 0) source.length else it + 2 }
                continue
            }
            c in "\"'`" -> {
                if (source.getOrNull(i) == c && source.getOrNull(i + 1) == c) {
                    val end = source.indexOf(c.toString().repeat(3), i + 2)
                    i = if (end < 0) source.length else end + 3
                    tokens.add(Token("...", start))
                    continue
                }
                while (i < source.length && source[i] != '\n') {
                    val ch = source[i++]
                    if (ch == c) break
                    if (ch == '\\' && i < source.length) i++
                }
            }
            c.isJavaIdentifierPart() -> while (i < source.length && source[i].isJavaIdentifierPart()) i++
            c in "([{" -> stack.addLast(tokens.size)
            c in ")]}" && stack.isNotEmpty() -> stack.removeLast().let { tokens[it].span = tokens.size - it }
        }
        tokens.add(Token(source.substring(start, i), start))
    }
    return tokens
}
