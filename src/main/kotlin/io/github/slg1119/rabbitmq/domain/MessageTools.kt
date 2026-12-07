package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*

const val ANSWER_BUDGET = 900 * 1024
const val MAX_SEARCH_FETCH = 500
const val SEARCH_PAYLOAD_BUDGET = 640 * 1024

fun looksTruncated(payload: String, encoding: String, bytes: Long): Boolean {
    if (encoding == "base64") {
        val clean = payload.filterNot(Char::isWhitespace)
        val pad = if (clean.endsWith("==")) 2 else if (clean.endsWith("=")) 1 else 0
        return clean.length.toLong() * 3 / 4 - pad < bytes
    }
    return utf8Bytes(payload).toLong() < bytes
}

private fun jsonBytes(value: JsonElement) = utf8Bytes(value.toString())

fun fitMessages(messages: List<JsonObject>, budget: Int = ANSWER_BUDGET): List<JsonObject> {
    fun payload(m: JsonObject) = m["payload"]!!.jsonPrimitive.content
    fun encoding(m: JsonObject) = m["encoding"]!!.jsonPrimitive.content
    fun trimmed(m: JsonObject, value: String) = JsonObject(m + mapOf("payload" to JsonPrimitive(value), "payloadTruncated" to JsonPrimitive(true)))
    val marked = messages.map { m ->
        if (looksTruncated(payload(m), encoding(m), m["bytes"]!!.jsonPrimitive.longOrNull ?: 0)) trimmed(m, payload(m)) else m
    }
    val sizes = marked.map { jsonBytes(JsonPrimitive(payload(it))) }
    val overhead = jsonBytes(buildJsonObject {
        put("messages", JsonArray(marked.map { trimmed(it, "") }))
        put("remaining", 9007199254740991L)
    })
    if (overhead.toLong() + sizes.sumOf { it.toLong() } <= budget) return marked
    var left = (budget - overhead).coerceAtLeast(0)
    val caps = IntArray(marked.size)
    val order = marked.indices.sortedBy { sizes[it] }
    order.forEachIndexed { k, i ->
        caps[i] = minOf(sizes[i], left / (order.size - k))
        left -= caps[i]
    }
    return marked.mapIndexed { i, m ->
        if (caps[i] >= sizes[i]) m else trimmed(m, trimPayload(payload(m), encoding(m), caps[i]))
    }
}

private fun trimPayload(payload: String, encoding: String, maxJson: Int): String {
    if (maxJson <= 2) return ""
    if (encoding == "base64") return payload.filterNot(Char::isWhitespace).take((maxJson - 2) / 4 * 4)
    var lo = 0
    var hi = minOf(payload.length, maxJson)
    while (lo < hi) {
        val mid = (lo + hi + 1) / 2
        if (jsonBytes(JsonPrimitive(payload.take(mid))) <= maxJson) lo = mid else hi = mid - 1
    }
    if (lo > 0 && lo < payload.length && payload[lo - 1].isHighSurrogate()) lo--
    return payload.take(lo)
}
