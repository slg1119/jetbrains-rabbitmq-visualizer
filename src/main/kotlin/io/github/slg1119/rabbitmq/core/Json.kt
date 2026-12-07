package io.github.slg1119.rabbitmq.core

import kotlinx.serialization.json.Json

val RmqJson = Json { ignoreUnknownKeys = true; explicitNulls = false; encodeDefaults = true }
