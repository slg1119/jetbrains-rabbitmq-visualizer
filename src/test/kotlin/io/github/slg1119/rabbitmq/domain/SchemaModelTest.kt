package io.github.slg1119.rabbitmq.domain

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class SchemaModelTest {
    private val key="/|orders.created"
    private fun add(store:ShapeStore,payload:String,count:Int=20):ShapeStore=(0 until count).fold(store){s,i->observe(s,key,payload,i.toLong())}
    @Test fun stable() {
        val initial:ShapeStore=emptyMap()
        val baseline=add(initial,"""{"id":1,"items":[{"sku":"A"}]}""")
        val current=add(baseline,"""{"id":2,"items":[{"sku":"B"}]}""")
        assertTrue(initial.isEmpty());assertNull(driftOf(current,key));assertNull(driftOf(current,"/|other"))
        assertEquals(20,current.getValue(key).baselineCount);assertEquals(20,current.getValue(key).recent.size)
        assertEquals(baseline.getValue(key).baseline,current.getValue(key).baseline)
    }
    @Test fun requiredRemoval() {
        val baseline=add(emptyMap(),"""{"id":1,"items":[{"sku":"A","count":2}]}""")
        val payload="""{"id":2,"items":[{"count":1}]}"""
        assertNull(driftOf(add(baseline,payload,19),key))
        assertEquals(ShapeDiff(emptyList(),listOf("items[].sku"),emptyList()),driftOf(add(baseline,payload),key))
    }
    @Test fun change() {
        assertEquals(ShapeDiff(listOf("paid"),emptyList(),listOf(ShapeChange("id","number","string"))),driftOf(add(add(emptyMap(),"""{"id":1}"""),"""{"id":"2","paid":true}"""),key))
    }
    @Test fun optional() {
        assertNull(driftOf(add(add(add(emptyMap(),"""{"id":1,"note":"gift"}""",10),"""{"id":2}""",10),"""{"id":3}"""),key))
    }
    @Test fun nonJson() {
        assertEquals(Shape.Leaf("text"),inferShape("order created"))
        for (v in listOf("aGVsbG8=","AAEC/w==","\u0000\u0001")) assertEquals(Shape.Leaf("binary"),inferShape(v))
        assertEquals(Shape.Leaf("string"),inferShape("\"hello\""))
    }
    @Test fun unions() {
        val shape=inferShape("""[{"sku":"A","qty":1},{"sku":null}]""")
        assertEquals(Shape.Array(Shape.Object(mapOf("qty" to ShapeField(Shape.Leaf("number"),true),"sku" to ShapeField(Shape.Union(listOf(Shape.Leaf("null"),Shape.Leaf("string"))),false)))),shape)
        assertEquals(Shape.Union(listOf(Shape.Leaf("boolean"),Shape.Leaf("number"))),mergeShape(mergeShape(inferShape("1"),inferShape("true")),inferShape("1")))
        assertEquals(shape,mergeShape(inferShape("[]"),shape))
    }
    @Test fun bounded() {
        val shape=inferShape((0 until 205).joinToString(",","{","}") { "\"f$it\":$it" }) as Shape.Object
        assertEquals(200,shape.fields.size)
        assertEquals(200,(mergeShape(shape,inferShape("""{"another":1}""")) as Shape.Object).fields.size)
        val a="""{"a":{"a":{"a":{"a":{"a":{"a":{"hidden":1}}}}}}}"""
        val b=a.replace("hidden","other").replace(":1",":true")
        assertEquals(ShapeDiff(emptyList(),emptyList(),emptyList()),diffShape(inferShape(a),inferShape(b)))
    }
    @Test fun prototypeNames() {
        assertEquals(ShapeDiff(listOf("__proto__","constructor"),emptyList(),emptyList()),diffShape(inferShape("{}"),inferShape("""{"__proto__":1,"constructor":2}""")))
    }
}
