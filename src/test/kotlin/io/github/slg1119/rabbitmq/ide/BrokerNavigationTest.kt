package io.github.slg1119.rabbitmq.ide

import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class BrokerNavigationTest {
    @Test fun `queue navigation payload`() {
        assertEquals(Json.parseToJsonElement("""{"tab":"queues","queue":{"vhost":"/","name":"orders.created"}}"""),
            navigationPayload(BrokerTarget(BrokerKind.QUEUE, "/", "orders.created")))
    }

    @Test fun `exchange navigation payload`() {
        assertEquals(Json.parseToJsonElement("""{"tab":"exchanges","exchange":{"vhost":"/shop","name":"events"}}"""),
            navigationPayload(BrokerTarget(BrokerKind.EXCHANGE, "/shop", "events")))
    }
}
