package io.github.slg1119.rabbitmq.handlers
import io.github.slg1119.rabbitmq.service.RabbitService
interface HandlerGroup { fun register(service: RabbitService) }
val ALL_HANDLER_GROUPS: List<HandlerGroup> = listOf(CoreHandlers,ConsoleHandlers,MessageHandlers,FlowHandlers,TapHandlers,WatchHandlers,ProfileHandlers,MfaHandlers,ClusterHandlers,StreamHandlers)
