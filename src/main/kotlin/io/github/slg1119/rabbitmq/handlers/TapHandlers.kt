package io.github.slg1119.rabbitmq.handlers
import io.github.slg1119.rabbitmq.service.RabbitService
object TapHandlers : HandlerGroup { override fun register(service: RabbitService) {} }
