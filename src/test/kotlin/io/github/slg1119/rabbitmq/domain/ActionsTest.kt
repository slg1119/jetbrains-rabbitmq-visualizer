package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/** Port of ui/src/actions.test.ts. */
class ActionsTest {
    private fun obj(vararg pairs: Pair<String, Any>) = pairs.associate { (k, v) ->
        k to when (v) { is String -> JsonPrimitive(v); is Number -> JsonPrimitive(v); is Boolean -> JsonPrimitive(v); else -> error("bad") }
    }

    @Test fun `parses key=value lines with typed values`() {
        val (values, errors) = parseKeyValues("tenant=acme\n\n# comment\nattempt = 3\nratio=0.5\nurgent=true\noff=false\ntoken=a=b\nzip=007\nbig=12345678901234567890")
        assertEquals(emptyList<String>(), errors)
        assertEquals(obj("tenant" to "acme", "attempt" to 3, "ratio" to 0.5, "urgent" to true, "off" to false, "token" to "a=b", "zip" to "007", "big" to "12345678901234567890"), values)
        assertEquals(JsonPrimitive(3), values["attempt"])
        assertTrue(values["zip"]!!.isString)
        assertTrue(values["big"]!!.isString)
        assertEquals(mapOf("a" to JsonPrimitive("1")), parseKeyValues("a=1", false).values)
        assertEquals(JsonPrimitive(-2), typedValue("-2"))
        assertEquals(JsonPrimitive(""), typedValue(""))
    }

    @Test fun `reports malformed and duplicate lines`() {
        val errors = parseKeyValues("novalue\n=x\na=1\na=2").errors
        assertEquals(3, errors.size)
        assertTrue(errors[0].contains("Line 1"))
        assertTrue(errors[2].contains("duplicate key \"a\""))
    }

    @Test fun `parses message properties`() {
        val ok = parseProperties("content_type=application/json\ncorrelation_id=c-1\npriority=5\nexpiration=60000\napp_id=orca")
        assertEquals(emptyList<String>(), ok.errors)
        assertEquals(ParsedProperties("application/json", obj("correlation_id" to "c-1", "priority" to 5, "expiration" to "60000", "app_id" to "orca")), ok.values)
        val bad = parseProperties("priority=high\nexpiration=soon\ncolour=red")
        assertEquals(3, bad.errors.size)
        assertTrue(bad.errors[2].contains("Unknown property \"colour\""))
    }

    @Test fun `payload helpers`() {
        assertTrue(isJsonContentType("application/json"))
        assertTrue(isJsonContentType("application/vnd.api+json; charset=utf-8"))
        assertFalse(isJsonContentType("text/plain"))
        assertEquals(PrettyPayload("{\n  \"a\": 1\n}", true), prettyPayload("{\"a\":1}", "string"))
        assertEquals(PrettyPayload("{\"a\":1}", false), prettyPayload("{\"a\":1}", "base64"))
        assertEquals(PrettyPayload("hello", false), prettyPayload("hello", "string"))
        assertEquals(3, wholeNumberIn("3", 1, 100))
        assertNull(wholeNumberIn("0", 1, 100))
        assertNull(wholeNumberIn("1.5", 1, 100))
        assertEquals(3, utf8Bytes("한"))
        assertEquals(ToneSummary("success", "Message published."), publishSummary(PublishSummaryResult(1, 1, 0)))
        assertEquals(ToneSummary("warning", "Message published, but not routed."), publishSummary(PublishSummaryResult(1, 0, 1)))
        assertEquals("Published 3 messages.", publishSummary(PublishSummaryResult(3, 3, 0)).text)
    }

    @Test fun `checks the publish form`() {
        val draft = PublishDraft(headers = "a=1", properties = "content_type=application/json", payload = "{\"ok\":true}", encoding = "string", repeat = "1")
        val ok = checkPublish(draft, "", "jobs")
        assertEquals(listOf<Any?>(emptyList<String>(), emptyList<String>(), 1, "application/json", mapOf("a" to JsonPrimitive(1))),
            listOf(ok.blockers, ok.warnings, ok.repeat, ok.contentType, ok.headers))
        assertEquals(1, checkPublish(draft.copy(payload = "nope"), "", "jobs").warnings.size)
        assertTrue(checkPublish(draft.copy(payload = "x".repeat(61 * 1024)), "", "jobs").blockers[0].contains("the limit is 60 KiB"))
        assertEquals(0, checkPublish(draft.copy(payload = "x".repeat(60 * 1024)), "", "jobs").blockers.size)
        assertTrue(checkPublish(draft.copy(repeat = "101"), "", "jobs").blockers[0].contains("Repeat"))
        assertTrue(checkPublish(draft.copy(encoding = "base64", payload = "%%"), "", "jobs").blockers[0].contains("base64"))
        assertTrue(checkPublish(draft, "", "").blockers[0].contains("routing key"))
        assertEquals(0, checkPublish(draft, "fanout", "").blockers.size)
    }
}
