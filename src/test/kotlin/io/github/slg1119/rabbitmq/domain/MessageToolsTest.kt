package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.util.Base64

/** Port of ui/src/message-tools.test.ts. */
class MessageToolsTest {
    private fun btoa(s: String) = Base64.getEncoder().encodeToString(s.toByteArray(Charsets.ISO_8859_1))
    private fun json(text: String) = RmqJson.parseToJsonElement(text).jsonObject

    @Test fun `fitMessages trims large payloads to a total budget and marks them`() {
        fun m(payload: String, bytes: Long = utf8Bytes(payload).toLong()) =
            PeekMessage(payload, "string", bytes, false, "", "q", JsonObject(emptyMap()), 0)
        val small = listOf(m("a"), m("b"))
        assertEquals(small, fitMessages(small, 10_000), "under budget: unchanged")
        val out = fitMessages(listOf(m("tiny"), m("\"".repeat(5000)), m("é".repeat(5000)), m("😀".repeat(3000))), 6000)
        assertTrue(utf8Bytes(RmqJson.encodeToString(PeekResult.serializer(), PeekResult(out, 0))) <= 6000)
        assertEquals("tiny", out[0].payload)
        assertNull(out[0].payloadTruncated)
        assertEquals(listOf(true, true, true), out.drop(1).map { it.payloadTruncated })
        assertEquals(5000L, out[1].bytes, "original size kept")
        assertTrue(out[3].payload.length % 2 == 0 && !out[3].payload.last().isHighSurrogate(), "no split surrogate pair")
        // A payload the server already cut is marked even when it fits.
        assertEquals(true, fitMessages(listOf(m("abc", 100)))[0].payloadTruncated)
        assertFalse(looksTruncated(btoa("hello"), "base64", 5))
        assertTrue(looksTruncated(btoa("hel"), "base64", 5))
    }

    @Test fun `detects a DLQ source by x-dead-letter-routing-key, then by name`() {
        val queues = listOf(
            DlqQueueInfo("orders", "/", json("""{"x-dead-letter-exchange":"","x-dead-letter-routing-key":"orders.failed"}""")),
            DlqQueueInfo("orders.failed", "/", JsonObject(emptyMap())),
            DlqQueueInfo("jobs", "/", JsonObject(emptyMap())),
            DlqQueueInfo("jobs.dlq", "/", JsonObject(emptyMap())),
            DlqQueueInfo("other", "staging", json("""{"x-dead-letter-routing-key":"jobs.dlq"}""")),
        )
        assertEquals(DlqSource("orders", "dead-letter-routing-key"), detectDlqSource(queues, "/", "orders.failed"))
        // The staging queue names jobs.dlq, but lives in another vhost: only a staging DLQ matches it.
        assertEquals(DlqSource("jobs", "name"), detectDlqSource(queues, "/", "jobs.dlq"))
        assertEquals(DlqSource("other", "dead-letter-routing-key"), detectDlqSource(queues, "staging", "jobs.dlq"))
        assertNull(detectDlqSource(queues, "staging", "orders.failed"))
        assertNull(detectDlqSource(queues, "/", "jobs"))
        assertEquals(DlqSource("a", "name"), detectDlqSource(listOf(DlqQueueInfo("a"), DlqQueueInfo("a-dlq")), "/", "a-dlq"))
    }

    @Test fun `strips x-death headers and keeps the rest`() {
        val props = json("""{"delivery_mode":2,"content_type":"application/json","headers":{"x-death":[{"count":1,"queue":"jobs"}],"x-first-death-reason":"rejected","x-first-death-queue":"jobs","x-last-death-reason":"rejected","tenant":"acme","x-retry":2}}""")
        assertTrue(hasDeathHeaders(props))
        val out = stripDeathHeaders(props)
        assertEquals(json("""{"delivery_mode":2,"content_type":"application/json","headers":{"tenant":"acme","x-retry":2}}"""), out)
        assertFalse(hasDeathHeaders(out))
        assertNotNull(props["headers"]!!.jsonObject["x-death"], "input is not changed")
        assertEquals(JsonObject(emptyMap()), stripDeathHeaders(json("""{"headers":{"x-death":[]}}""")))
        assertEquals(json("""{"priority":1}"""), stripDeathHeaders(json("""{"priority":1}""")))
    }

    @Test fun `parses redrive counts and words results`() {
        assertEquals(RedriveCount.All, parseRedriveCount("all"))
        assertEquals(RedriveCount.All, parseRedriveCount(" ALL "))
        assertEquals(RedriveCount.Count(3), parseRedriveCount("3"))
        assertEquals(RedriveCount.Count(10000), parseRedriveCount("10000"))
        assertNull(parseRedriveCount("10001"))
        assertNull(parseRedriveCount("0"))
        assertNull(parseRedriveCount("1.5"))
        assertEquals(ToneSummary("success", "Moved 3 messages to jobs."), redriveSummary(RedriveResult(3, 0, 0, "republish"), "jobs"))
        assertEquals("No messages to move.", redriveSummary(RedriveResult(0, 0, 0, "shovel"), "jobs").text)
        val partial = redriveSummary(RedriveResult(2, 3, 3, "republish", "boom"), "jobs")
        assertEquals("warning", partial.tone)
        assertTrue(Regex("3 messages were returned to the source queue\\. Stopped: boom").containsMatchIn(partial.text))
        assertEquals("danger", redriveSummary(RedriveResult(2, 3, 1, "republish"), "jobs").tone)
    }

    private fun msg(
        payload: String = "{\"order\":42,\"status\":\"FAILED\"}", encoding: String = "string", bytes: Long = 30,
        properties: JsonObject = json("""{"headers":{"tenant":"acme"},"content_type":"application/json"}"""),
    ) = PeekMessage(payload, encoding, bytes, false, "orders", "orders.created", properties, 0)

    @Test @DisplayName("search matcher: text, regex and invalid regex")
    fun `search matcher - text, regex and invalid regex`() {
        assertEquals("none", parseQuery("").kind)
        assertEquals("text", parseQuery("abc").kind)
        assertEquals("regex", parseQuery("/a+b/i").kind)
        assertEquals("error", parseQuery("/(/").kind)
        val m = msg()
        assertTrue(messageMatcher("failed").test(m), "payload, case-insensitive")
        assertTrue(messageMatcher("ACME").test(m), "headers")
        assertTrue(messageMatcher("application/json").test(m), "properties")
        assertTrue(messageMatcher("orders.created").test(m), "routing key")
        assertFalse(messageMatcher("missing").test(m))
        assertTrue(messageMatcher("/\"order\":\\d+/").test(m))
        assertFalse(messageMatcher("/^FAILED$/").test(m))
        assertTrue(messageMatcher("/status\":\"failed/i").test(m))
        val bad = messageMatcher("/[unclosed/")
        assertTrue((bad.error ?: "").contains("Invalid regular expression"))
        assertFalse(bad.active)
        assertTrue(bad.test(m), "an invalid regex does not hide messages")
        assertFalse(messageMatcher("  ").active)
        // Base64 payloads are searched as decoded text too.
        assertTrue(messageMatcher("hello").test(msg(payload = btoa("hello world"), encoding = "base64", properties = JsonObject(emptyMap()))))
    }

    @Test fun `export JSON and file names`() {
        val data = json(exportMessages("/", "jobs", listOf(msg(), msg(payload = "cut", bytes = 100)), "failed", java.time.Instant.parse("2026-01-02T00:00:00Z").toEpochMilli()))
        assertEquals(JsonPrimitive("jobs"), data["queue"])
        assertEquals(JsonPrimitive("failed"), data["filter"])
        assertEquals(JsonPrimitive(2), data["count"])
        assertEquals(JsonPrimitive("2026-01-02T00:00:00.000Z"), data["exportedAt"])
        val messages = data["messages"]!!.jsonArray
        assertEquals(JsonPrimitive("orders.created"), messages[0].jsonObject["routingKey"])
        assertNull(messages[0].jsonObject["truncated"])
        assertEquals(JsonPrimitive(true), messages[1].jsonObject["truncated"])
        assertNull(json(exportMessages("/", "q", emptyList(), "", 0))["filter"])
        assertEquals("orders_dead_letters_1", safeFileName("orders/dead letters:1"))
        assertEquals("queue", safeFileName("///"))
    }

    private fun fields(payload: String) = PublishFields(true, "a=1", "content_type=application/json", payload, "string", "")

    @Test fun `template store helpers`() {
        val target = queueKey("/", "jobs")
        var store = saveTemplate(emptyMap(), target, " first ", fields("{\"n\":1}"), 1)
        store = saveTemplate(store, GLOBAL_SCOPE, "shared", fields("{\"g\":1}"), 2)
        store = saveTemplate(store, target, "second", fields("{\"n\":2}"), 3)
        store = saveTemplate(store, target, "first", fields("{\"n\":3}"), 4)
        assertSame(store, saveTemplate(store, target, "   ", fields("x"), 5), "blank names are ignored")
        val options = templatesFor(store, target)
        assertEquals(listOf("first", "second", "shared (global)"), options.map { it.label })
        assertEquals("{\"n\":3}", options[0].template.payload, "same name replaces")
        assertEquals(TemplateRef(GLOBAL_SCOPE, "shared"), splitTemplateValue(options[2].value))
        assertNull(splitTemplateValue("nope"))
        assertEquals(listOf("shared (global)"), templatesFor(store, queueKey("/", "other")).map { it.label })
        store = deleteTemplate(store, target, "first")
        store = deleteTemplate(store, target, "second")
        assertNull(store[target])
        assertEquals(1, store[GLOBAL_SCOPE]!!.size)
    }

    @Test fun `publish history keeps 20 per target and cuts payloads to 8 KiB`() {
        val target = queueKey("/", "jobs")
        var store: PublishHistoryStore = emptyMap()
        for (i in 0 until 25) store = recordPublish(store, target, fields("{\"i\":$i}"), 1, i.toLong())
        val entries = store[target]!!
        assertEquals(MAX_PUBLISH_HISTORY, entries.size)
        assertEquals("{\"i\":24}", entries[0].payload)
        val big = recordPublish(emptyMap(), target, fields("한".repeat(5000)), 2, 1)[target]!![0]
        assertTrue(big.truncated)
        assertEquals(2, big.repeat)
        assertTrue(utf8Bytes(big.payload) <= 8 * 1024)
        assertEquals("한".repeat(2730), big.payload, "cut on a character boundary")
        var many: PublishHistoryStore = emptyMap()
        for (i in 0 until 55) many = recordPublish(many, "queue:/q$i", fields("x"), 1, i.toLong())
        assertEquals(50, many.size)
        assertNull(many["queue:/q0"], "oldest targets drop first")
        assertEquals("{ \"a\": 1 }", payloadPreview("  {\n \"a\": 1\n}  "))
        assertEquals(80, payloadPreview("x".repeat(100)).length)
        assertEquals("(empty payload)", payloadPreview(""))
        assertEquals(TruncatedText("abc", false), truncateUtf8("abc", 10))
    }
}
