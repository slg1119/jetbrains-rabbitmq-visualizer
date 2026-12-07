// Pure comparison of portable broker definitions; account and runtime data are excluded.
package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*

typealias DefinitionItem = JsonObject
typealias NormalizedDefinitions = Map<String, List<DefinitionItem>>
data class DefinitionChange(val key: String, val file: DefinitionItem, val broker: DefinitionItem, val fields: List<String>)
data class DefinitionKindDiff(
    val added: List<DefinitionItem> = emptyList(),
    val removed: List<DefinitionItem> = emptyList(),
    val changed: List<DefinitionChange> = emptyList(),
)
typealias DefinitionsDiff = Map<String, DefinitionKindDiff>

private val portableFields = linkedMapOf(
    "vhosts" to listOf("name", "description", "tags", "default_queue_type", "metadata"),
    "queues" to listOf("vhost", "name", "type", "durable", "auto_delete", "arguments"),
    "exchanges" to listOf("vhost", "name", "type", "durable", "auto_delete", "internal", "arguments"),
    "bindings" to listOf("vhost", "source", "destination", "destination_type", "routing_key", "arguments"),
    "policies" to listOf("vhost", "name", "pattern", "apply-to", "definition", "priority"),
)
private val sensitive = Regex("password|passwd|passphrase", RegexOption.IGNORE_CASE)

private fun canonical(value: JsonElement): JsonElement? = when (value) {
    is JsonArray -> JsonArray(value.map { canonical(it) ?: JsonNull })
    is JsonObject -> JsonObject(value.keys.sorted().filterNot { sensitive.containsMatchIn(it) }
        .mapNotNull { key -> canonical(value.getValue(key))?.let { key to it } }.toMap())
    is JsonPrimitive -> if (value == JsonNull || value.isString || value.booleanOrNull != null) value
        else value.doubleOrNull?.takeIf { it.isFinite() }?.let(::jsNumber)
}

private fun keyOf(kind: String, item: DefinitionItem): String {
    fun str(key: String) = (item[key] as? JsonPrimitive)?.takeIf { it.isString }?.content.orEmpty()
    if (kind == "vhosts") return str("name")
    val vhost = str("vhost")
    return if (kind == "bindings")
        "$vhost/${str("source")}→${str("destination")}(${str("destination_type")})#${str("routing_key")}"
    else "$vhost/${str("name")}"
}

fun normalizeDefinitions(json: JsonElement?): NormalizedDefinitions {
    val source = json as? JsonObject ?: JsonObject(emptyMap())
    return portableFields.mapValues { (kind, fields) ->
        (source[kind] as? JsonArray).orEmpty().mapNotNull { raw ->
            val record = raw as? JsonObject ?: return@mapNotNull null
            JsonObject(fields.sorted().mapNotNull { field ->
                record[field]?.let(::canonical)?.let { field to it }
            }.toMap())
        }.sortedWith(compareBy({ keyOf(kind, it) }, { it.toString() }))
    }
}

/** Arguments and policy definitions are compared structurally; field names are top-level keys. */
fun diffDefinitions(file: JsonElement?, broker: JsonElement?): DefinitionsDiff {
    val a = normalizeDefinitions(file)
    val b = normalizeDefinitions(broker)
    return portableFields.keys.associateWith { kind ->
        val left = a.getValue(kind).groupBy { keyOf(kind, it) }
        val right = b.getValue(kind).groupBy { keyOf(kind, it) }
        val added = mutableListOf<DefinitionItem>()
        val removed = mutableListOf<DefinitionItem>()
        val changed = mutableListOf<DefinitionChange>()
        for (key in (left.keys + right.keys).sorted()) {
            val remainingBroker = right[key].orEmpty().toMutableList()
            val remainingFile = mutableListOf<DefinitionItem>()
            // Cancel exact matches first, then pair unmatched duplicate identities deterministically.
            for (item in left[key].orEmpty()) {
                val index = remainingBroker.indexOfFirst { item == it }
                if (index >= 0) remainingBroker.removeAt(index) else remainingFile.add(item)
            }
            val paired = minOf(remainingFile.size, remainingBroker.size)
            for (i in 0 until paired) {
                val f = remainingFile[i]
                val r = remainingBroker[i]
                val fields = (f.keys + r.keys).sorted().filter { f[it] != r[it] }
                changed.add(DefinitionChange(key, f, r, fields))
            }
            removed.addAll(remainingFile.drop(paired))
            added.addAll(remainingBroker.drop(paired))
        }
        DefinitionKindDiff(added, removed, changed)
    }
}

fun formatDefinitions(json: JsonElement?): String =
    jsonPretty(JsonObject(normalizeDefinitions(json).mapValues { JsonArray(it.value) }))

/** Counts only, so notification text never includes data from either input file. */
fun summarizeDefinitionsDiff(diff: DefinitionsDiff): String {
    val parts = mutableListOf<String>()
    var count = 0
    val singular = mapOf("vhosts" to "vhost", "queues" to "queue", "exchanges" to "exchange",
        "bindings" to "binding", "policies" to "policy")
    fun append(kind: String, n: Int, describe: (String) -> String) {
        if (n == 0) return
        count += n
        val noun = if (n == 1) singular.getValue(kind) else kind
        parts.add("$n ${describe(noun)}")
    }
    for ((kind, result) in diff) append(kind, result.added.size) { "$it only on the broker" }
    for ((kind, result) in diff) append(kind, result.removed.size) { "$it missing on the broker" }
    for ((kind, result) in diff) append(kind, result.changed.size) { "changed $it" }
    return if (count == 0) "No differences." else "$count ${if (count == 1) "difference" else "differences"}: ${parts.joinToString(", ")}"
}
