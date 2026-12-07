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
