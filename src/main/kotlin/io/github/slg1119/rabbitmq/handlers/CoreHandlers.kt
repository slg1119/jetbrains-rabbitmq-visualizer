package io.github.slg1119.rabbitmq.handlers
import io.github.slg1119.rabbitmq.service.RabbitService
import io.github.slg1119.rabbitmq.core.RmqJson
import io.github.slg1119.rabbitmq.domain.Snapshot
object CoreHandlers : HandlerGroup {
    override fun register(service: RabbitService) {
        service.registry.handle("rmq.snapshot") { RmqJson.encodeToJsonElement(Snapshot.serializer(),if(service.snapshot.status=="idle")service.poll() else service.snapshot) }
        service.registry.handle("rmq.refresh") { RmqJson.encodeToJsonElement(Snapshot.serializer(),service.poll()) }
    }
}
