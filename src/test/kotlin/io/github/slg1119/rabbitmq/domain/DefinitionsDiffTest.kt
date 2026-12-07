package io.github.slg1119.rabbitmq.domain

import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class DefinitionsDiffTest {
    private fun obj(text: String) = Json.parseToJsonElement(text).jsonObject
    private val queue = obj("""{"name":"orders.created","vhost":"/shop","durable":true,"auto_delete":false,"arguments":{"x-message-ttl":1000,"x-max-length":100}}""")
    private val binding = obj("""{"vhost":"/shop","source":"orders","destination":"orders.created","destination_type":"queue","routing_key":"created","arguments":{}}""")
    private val base = buildJsonObject {
        put("vhosts", JsonArray(listOf(obj("""{"name":"/shop"}"""))))
        put("queues", JsonArray(listOf(queue)))
        put("exchanges", JsonArray(listOf(obj("""{"name":"orders","vhost":"/shop","type":"topic","durable":true,"internal":false,"arguments":{}}"""))))
        put("bindings", JsonArray(listOf(binding)))
        put("policies", JsonArray(listOf(obj("""{"vhost":"/shop","name":"orders-ttl","pattern":"^orders","apply-to":"queues","definition":{"message-ttl":1000},"priority":0}"""))))
    }
    private fun definitions(kind: String, vararg items: JsonObject) = JsonObject(base + (kind to JsonArray(items.toList())))

    @Test fun identicalDefinitions() {
        val broker = definitions("queues", JsonObject(queue + obj("""{"arguments":{"x-max-length":100,"x-message-ttl":1000},"state":"running","messages":42}""")))
        for (diff in diffDefinitions(base, broker).values) assertEquals(DefinitionKindDiff(), diff)
        assertEquals(formatDefinitions(base), formatDefinitions(broker))
    }

    @Test fun extraBrokerQueue() {
        val extra = JsonObject(queue + ("name" to JsonPrimitive("email.send")))
        val diff = diffDefinitions(base, definitions("queues", extra, queue)).getValue("queues")
        assertEquals(listOf(extra), diff.added)
        assertEquals(emptyList<JsonObject>(), diff.removed)
    }

    @Test fun missingBrokerBinding() {
        assertEquals(listOf(binding), diffDefinitions(base, definitions("bindings")).getValue("bindings").removed)
    }

    @Test fun changedQueueArguments() {
        val changed = JsonObject(queue + ("arguments" to JsonObject(queue.getValue("arguments").jsonObject + ("x-message-ttl" to JsonPrimitive(2000)))))
        assertEquals(listOf(DefinitionChange("/shop/orders.created", queue, changed, listOf("arguments"))),
            diffDefinitions(base, definitions("queues", changed)).getValue("queues").changed)
    }

    @Test fun accountDataAndSecretsNeverReachOutput() {
        val rawQueue = JsonObject(queue + obj("""{"password":"fictional-secret","messages":100,"state":"running","arguments":{"x-message-ttl":1000,"x-max-length":100,"x-password":"fictional-secret","nested":{"password_hash":"fictional-secret","keep":true}}}"""))
        val raw = JsonObject(definitions("queues", rawQueue) + obj("""{"rabbit_version":"4.2","users":[{"name":"fictional-user","password_hash":"fictional-secret"}],"permissions":[{"user":"fictional-user"}],"topic_permissions":[],"parameters":[],"global_parameters":[]}"""))
        val formatted = formatDefinitions(raw)
        for (excluded in listOf("fictional-user", "fictional-secret", "password", "users", "permissions", "rabbit_version", "messages", "state")) {
            assertFalse(formatted.contains(excluded), excluded)
        }
        assertEquals(obj("""{"x-message-ttl":1000,"x-max-length":100,"nested":{"keep":true}}"""),
            normalizeDefinitions(raw).getValue("queues").first()["arguments"])
        assertEquals(formatted, formatDefinitions(Json.parseToJsonElement(formatted)))
        assertFalse(diffDefinitions(base, raw).toString().contains("fictional-secret"))
    }

    @Test fun duplicateBindingIdentities() {
        fun withMatch(value: String) = JsonObject(binding + ("arguments" to buildJsonObject { put("x-match", value) }))
        val first = withMatch("all")
        val second = withMatch("any")
        val third = withMatch("all-with-x")
        val diff = diffDefinitions(definitions("bindings", first, second), definitions("bindings", third, second)).getValue("bindings")
        assertEquals(DefinitionKindDiff(changed = listOf(DefinitionChange("/shop/orders→orders.created(queue)#created", first, third, listOf("arguments")))), diff)
    }

    @Test fun sortsListsAndHandlesNonObjectInput() {
        val extra = JsonObject(queue + ("name" to JsonPrimitive("email.send")))
        assertEquals(formatDefinitions(definitions("queues", queue, extra)), formatDefinitions(definitions("queues", extra, queue)))
        assertEquals(listOf("vhosts", "queues", "exchanges", "bindings", "policies").associateWith { emptyList<JsonObject>() }, normalizeDefinitions(null))
    }

    @Test fun summary() {
        assertEquals("3 differences: 1 queue only on the broker, 1 binding missing on the broker, 1 changed queue",
            summarizeDefinitionsDiff(mapOf("queues" to DefinitionKindDiff(added = listOf(queue), changed = listOf(DefinitionChange("q", queue, queue, emptyList()))),
                "bindings" to DefinitionKindDiff(removed = listOf(binding)))))
    }
}
