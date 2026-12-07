package io.github.slg1119.rabbitmq.service
interface TapEngine { suspend fun stopAll() }
object NoopTapEngine : TapEngine { override suspend fun stopAll() {} }
