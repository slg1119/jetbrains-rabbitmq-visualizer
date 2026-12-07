package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*

data class ShapeField(val shape: Shape, val optional: Boolean)
sealed interface Shape {
    val kind: String
    data class Object(val fields: Map<String, ShapeField>) : Shape { override val kind = "object" }
    data class Array(val element: Shape?) : Shape { override val kind = "array" }
    data class Union(val variants: List<Shape>) : Shape { override val kind = "union" }
    data class Leaf(override val kind: String) : Shape
}
data class ShapeChange(val path: String, val from: String, val to: String)
data class ShapeDiff(val added: List<String>, val removed: List<String>, val changed: List<ShapeChange>)
data class ShapeObservation(val at: Long, val shape: Shape)
data class ShapeHistory(val baseline: Shape, val baselineCount: Int, val recent: List<ShapeObservation>)
typealias ShapeStore = Map<String, ShapeHistory>

private const val MAX_DEPTH = 6
private const val MAX_FIELDS = 200
private const val WINDOW = 20

private fun looksBinary(payload: String): Boolean {
    if (payload.any { it.code in 0..8 || it.code in 11..12 || it.code in 14..31 || it.code == 127 }) return true
    val s = payload.filterNot { it.isWhitespace() }
    if (s.isEmpty() || s.length % 4 != 0 || !Regex("[A-Za-z0-9+/]+={0,2}").matches(s)) return false
    return s.endsWith("=") || '+' in s || '/' in s ||
        (s.length >= 8 && s.any { it in 'A'..'Z' } && s.any { it in 'a'..'z' } && s.any { it in '0'..'9' })
}

fun inferShape(payload: String): Shape {
    val value = try { Json.parseToJsonElement(payload) } catch (_: IllegalArgumentException) {
        return Shape.Leaf(if (looksBinary(payload)) "binary" else "text")
    }
    fun visit(v: JsonElement, depth: Int): Shape = when (v) {
        JsonNull -> Shape.Leaf("null")
        is JsonArray -> Shape.Array(if (depth >= MAX_DEPTH) null else mergeAll(v.map { visit(it, depth + 1) }))
        is JsonObject -> Shape.Object(if (depth >= MAX_DEPTH) emptyMap() else v.keys.sorted().take(MAX_FIELDS)
            .associateWith { ShapeField(visit(v.getValue(it), depth + 1), false) })
        is JsonPrimitive -> Shape.Leaf(when {
            v.isString -> "string"
            v.booleanOrNull != null -> "boolean"
            v.doubleOrNull != null -> "number"
            else -> if (looksBinary(payload)) "binary" else "text"
        })
    }
    return visit(value, 0)
}
private fun mergeAll(shapes: List<Shape>): Shape? = shapes.reduceOrNull(::mergeShape)
fun mergeShape(a: Shape, b: Shape): Shape {
    if (a is Shape.Object && b is Shape.Object) return Shape.Object((a.fields.keys + b.fields.keys).sorted().take(MAX_FIELDS).associateWith { key ->
        val left = a.fields[key]; val right = b.fields[key]
        if (left != null && right != null) ShapeField(mergeShape(left.shape, right.shape), left.optional || right.optional)
        else ShapeField((left ?: right!!).shape, true)
    })
    if (a is Shape.Array && b is Shape.Array) return Shape.Array(if (a.element != null && b.element != null) mergeShape(a.element, b.element) else a.element ?: b.element)
    if (a.kind == b.kind && a !is Shape.Union) return a
    val variants = sortedMapOf<String, Shape>()
    fun add(shape: Shape) {
        if (shape is Shape.Union) shape.variants.forEach(::add)
        else variants.merge(shape.kind, shape, ::mergeShape)
    }
    add(a); add(b)
    return if (variants.size == 1) variants.values.first() else Shape.Union(variants.values.toList())
}
private fun branches(shape: Shape) = if (shape is Shape.Union) shape.variants else listOf(shape)
private fun label(shape: Shape) = branches(shape).map { it.kind }.sorted().joinToString(" | ")
fun diffShape(baseline: Shape, current: Shape): ShapeDiff {
    val added = mutableListOf<String>(); val removed = mutableListOf<String>(); val changed = mutableListOf<ShapeChange>()
    fun walk(a: Shape, b: Shape, path: String) {
        val from = label(a); val to = label(b)
        if (from != to) changed.add(ShapeChange(path, from, to))
        for (left in branches(a)) {
            val right = branches(b).find { it.kind == left.kind }
            if (left is Shape.Object && right is Shape.Object) {
                for (key in (left.fields.keys + right.fields.keys).sorted()) {
                    val x = left.fields[key]; val y = right.fields[key]
                    val next = if (path.isEmpty()) key else "$path.$key"
                    if (x == null) added.add(next)
                    else if (y == null) { if (!x.optional) removed.add(next) }
                    else walk(x.shape, y.shape, next)
                }
            } else if (left is Shape.Array && right is Shape.Array && left.element != null && right.element != null) walk(left.element, right.element, "$path[]")
        }
    }
    walk(baseline, current, "")
    return ShapeDiff(added, removed, changed)
}
fun observe(store: ShapeStore, key: String, payload: String, at: Long): ShapeStore {
    val shape = inferShape(payload)
    val prev = store[key]
    val baseline = if (prev == null) shape else if (prev.baselineCount < WINDOW) mergeShape(prev.baseline, shape) else prev.baseline
    return store + (key to ShapeHistory(baseline, minOf(WINDOW, (prev?.baselineCount ?: 0) + 1),
        (prev?.recent.orEmpty() + ShapeObservation(at, shape)).takeLast(WINDOW)))
}
fun driftOf(store: ShapeStore, key: String): ShapeDiff? {
    val history = store[key] ?: return null
    val recent = mergeAll(history.recent.map { it.shape }) ?: return null
    return diffShape(history.baseline, recent).takeIf { it.added.isNotEmpty() || it.removed.isNotEmpty() || it.changed.isNotEmpty() }
}
