package io.github.slg1119.rabbitmq.core

import kotlinx.serialization.json.*
import java.nio.file.Path

interface KeyValueStore {
    suspend fun get(key: String): JsonElement?
    suspend fun set(key: String, value: JsonElement)
    suspend fun delete(key: String)
    suspend fun keys(): List<String>
    fun onDidChange(listener: (key: String) -> Unit): AutoCloseable
}
interface SettingsStore {
    fun all(): JsonObject
    fun get(key: String): JsonElement?
    fun set(key: String, value: JsonElement)
    fun onDidChange(listener: (key: String) -> Unit): AutoCloseable
}
interface SecretStore {
    suspend fun get(key: String): String?
    suspend fun set(key: String, value: String)
    suspend fun delete(key: String)
}
data class StatusBarState(val text: String, val tone: String, val tooltip: String)
interface Host {
    val storage: KeyValueStore
    val settings: SettingsStore
    val secrets: SecretStore
    fun emit(event: String, payload: JsonElement)
    fun statusBar(state: StatusBarState)
    fun notify(title: String, body: String)
    fun log(message: String)
    fun workspaceRoot(): Path?
    fun onWorkspaceChanged(listener: () -> Unit): AutoCloseable
    suspend fun saveFile(suggestedName: String, mimeType: String, data: ByteArray): String
    fun openExternal(url: String): Boolean
}
