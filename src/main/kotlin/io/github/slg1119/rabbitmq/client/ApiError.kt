package io.github.slg1119.rabbitmq.client

class ApiError(message: String, val status: Int?) : Exception(message)
