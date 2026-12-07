package io.github.slg1119.rabbitmq.handlers
import io.github.slg1119.rabbitmq.service.RabbitService
object ConsoleHandlers : HandlerGroup { override fun register(service: RabbitService) {} }
