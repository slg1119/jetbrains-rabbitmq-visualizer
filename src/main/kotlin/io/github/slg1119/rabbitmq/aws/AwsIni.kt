package io.github.slg1119.rabbitmq.aws

import java.util.Locale

object AwsIni {
    fun parse(text: String): Map<String, Map<String, String>> {
        val sections = linkedMapOf<String, MutableMap<String, String>>()
        var section: MutableMap<String, String>? = null
        var parentIndent: Int? = null
        for (raw in text.removePrefix("\uFEFF").lineSequence()) {
            val line = raw.trim()
            if (line.isEmpty() || line.startsWith('#') || line.startsWith(';')) continue
            if (line.startsWith('[') && line.endsWith(']')) {
                section = sections.getOrPut(line.substring(1, line.length - 1).trim()) { linkedMapOf() }
                parentIndent = null
                continue
            }
            val current = section ?: continue
            val indent = raw.indexOfFirst { !it.isWhitespace() }
            if (parentIndent?.let { indent > it } == true) continue
            val equals = line.indexOf('=')
            if (equals <= 0) continue
            val key = line.substring(0, equals).trim().lowercase(Locale.ROOT)
            val value = line.substring(equals + 1).trim()
            current[key] = value
            parentIndent = if (value.isEmpty()) indent else null
        }
        return sections
    }
}
