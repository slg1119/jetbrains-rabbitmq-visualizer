package io.github.slg1119.rabbitmq.bridge

import io.github.slg1119.rabbitmq.broker.SQS
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.PeekMessage
import io.github.slg1119.rabbitmq.rmqfile.rmqContent
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.serialization.json.*
import java.util.Base64
import java.util.Locale

val IDE_CAPABILITIES = listOf("navigate", "findUsages", "openMessage", "diffMessages", "saveRmq")

data class MessageText(val title: String, val content: String)
data class OpenMessage(val message: MessageText, val language: String)
data class DiffMessages(val left: MessageText, val right: MessageText, val language: String)

private fun stringField(value: JsonElement?, field: String, max: Int, allowEmpty: Boolean = false): String {
    val string = (value as? JsonPrimitive)?.takeIf { it.isString }?.content
        ?: throw failure("invalid_params", "Invalid $field")
    if ((!allowEmpty && string.isEmpty()) || string.length > max) throw failure("invalid_params", "Invalid $field")
    return string
}
private fun messageText(value: JsonElement?): MessageText {
    val obj = value as? JsonObject ?: throw failure("invalid_params", "Invalid message")
    val content = stringField(obj["content"], "content", 1024 * 1024, true)
    if (content.toByteArray(Charsets.UTF_8).size > 1024 * 1024) throw failure("invalid_params", "Invalid content")
    return MessageText(stringField(obj["title"], "title", 200), content)
}
private fun language(params: JsonObject): String = stringField(params["language"], "language", 4)
    .takeIf { it in setOf("json", "text") } ?: throw failure("invalid_params", "Invalid language")

private fun rmqMessage(params: JsonObject): MessageText {
    val message = params["message"] as? JsonObject ?: throw failure("invalid_params", "Invalid message")
    fun boolean(key: String) = (message[key] as? JsonPrimitive)?.takeUnless { it.isString }?.booleanOrNull
        ?: throw failure("invalid_params", "Invalid $key")
    fun count(key: String) = (message[key] as? JsonPrimitive)?.takeUnless { it.isString }?.longOrNull?.takeIf { it >= 0 }
        ?: throw failure("invalid_params", "Invalid $key")
    if ("payloadTruncated" in message && boolean("payloadTruncated")) throw failure("invalid_params", "The payload was trimmed")
    val title = stringField(params["title"], "title", 120)
    val vhost = stringField(params["vhost"], "vhost", 255)
    stringField(params["queue"], "queue", 255)
    val peek = PeekMessage(
        payload = stringField(message["payload"], "payload", 1024 * 1024, true),
        encoding = stringField(message["encoding"], "encoding", 6).takeIf { it == "string" || it == "base64" }
            ?: throw failure("invalid_params", "Invalid encoding"),
        bytes = count("bytes"),
        redelivered = boolean("redelivered"),
        exchange = stringField(message["exchange"], "exchange", 255, true),
        routingKey = stringField(message["routingKey"], "routingKey", 255, true),
        properties = message["properties"] as? JsonObject ?: throw failure("invalid_params", "Invalid properties"),
        remaining = count("remaining"),
    )
    return MessageText(title, rmqContent(title, vhost, peek))
}

class BridgeRouter(
    private val service: RabbitService,
    private val colorScheme: () -> String = {"light"},
    private val findUsages: ((String) -> Unit)? = null,
    private val ready: (() -> Unit)? = null,
    private val openMessage: ((OpenMessage) -> Unit)? = null,
    private val diffMessages: ((DiffMessages) -> Unit)? = null,
    private val saveRmq: (suspend (MessageText) -> String)? = null,
) {
    private suspend fun ideRequest(method: String, params: JsonObject): JsonObject = when(method) {
        "ide.capabilities" -> buildJsonObject {
            put("capabilities", JsonArray(IDE_CAPABILITIES.filter {
                when (it) {
                    "navigate", "findUsages" -> findUsages != null
                    "openMessage" -> openMessage != null
                    "diffMessages" -> diffMessages != null
                    "saveRmq" -> saveRmq != null
                    else -> false
                }
            }.map(::JsonPrimitive)))
        }
        "ide.findUsages" -> {
            val find = findUsages ?: throw failure("not_found", "IDE search unavailable")
            find(text(params["name"], "name"))
            buildJsonObject {}
        }
        "ide.openMessage" -> {
            val open = openMessage ?: throw failure("not_found", "IDE editor unavailable")
            open(OpenMessage(messageText(params), language(params)))
            buildJsonObject {}
        }
        "ide.diffMessages" -> {
            val diff = diffMessages ?: throw failure("not_found", "IDE diff unavailable")
            diff(DiffMessages(messageText(params["left"]), messageText(params["right"]), language(params)))
            buildJsonObject {}
        }
        "ide.saveRmq" -> {
            val save = saveRmq ?: throw failure("not_found", "IDE save unavailable")
            if (service.snapshot.broker == SQS) throw failure("not_permitted", "Saving .rmq files requires RabbitMQ.")
            val path = save(rmqMessage(params))
            buildJsonObject { put("path", path) }
        }
        "ide.ready" -> {
            ready?.invoke()
            buildJsonObject {}
        }
        else -> throw failure("not_found", "Unknown method $method")
    }
    private val host = service.host
    suspend fun dispatch(method: String, params: JsonObject): JsonObject {
        return try {
            val result = when(method) {
                "plugin.request" -> {
                    val name = text(params["name"], "name")
                    if (name.startsWith("ide.")) ideRequest(name, params["input"] as? JsonObject ?: buildJsonObject {})
                    else service.registry.dispatch(name, params["input"])
                }
                "ide.capabilities", "ide.findUsages", "ide.openMessage", "ide.diffMessages", "ide.saveRmq", "ide.ready" -> ideRequest(method, params)
                "storage.get" -> host.storage.get(text(params["key"],"key"))
                "storage.set" -> {host.storage.set(text(params["key"],"key"),params["value"] ?: JsonNull);JsonNull}
                "storage.delete" -> {host.storage.delete(text(params["key"],"key"));JsonNull}
                "storage.keys" -> JsonArray(host.storage.keys().map{JsonPrimitive(it)})
                "settings.get" -> if(params["key"]==null) host.settings.all() else host.settings.get(text(params["key"],"key"))
                "settings.set" -> {host.settings.set(text(params["key"],"key"),params["value"] ?: JsonNull);JsonNull}
                // Credentials are write-only at the UI boundary. Only Kotlin connections read the store.
                "secrets.get" -> JsonNull
                "secrets.set" -> {host.secrets.set(text(params["key"],"key"),text(params["value"],"value",true));JsonNull}
                "secrets.delete" -> {host.secrets.delete(text(params["key"],"key"));JsonNull}
                "files.saveAs" -> {
                    val data = if(params["dataBase64"] != null) Base64.getDecoder().decode(text(params["dataBase64"],"dataBase64",true)) else text(params["data"],"data",true).toByteArray()
                    buildJsonObject { put("status",host.saveFile(text(params["suggestedName"],"suggestedName"),text(params["mimeType"],"mimeType"),data)) }
                }
                "shell.openExternal" -> {
                    val url=text(params["url"],"url");val uri=runCatching{java.net.URI.create(url)}.getOrNull()
                    buildJsonObject{put("opened",uri?.scheme?.lowercase() in setOf("http","https") && host.openExternal(url))}
                }
                "env.get" -> buildJsonObject {put("locale",Locale.getDefault().toLanguageTag());put("colorScheme",colorScheme())}
                else -> throw failure("not_found","Unknown method $method")
            }
            buildJsonObject {put("ok",true);put("value",result ?: JsonNull)}
        }catch(e:Exception){
            val rpc = e as? RpcError ?: failure("action_failed","Request failed")
            buildJsonObject{put("ok",false);putJsonObject("error"){put("code",rpc.code);put("message",rpc.message ?: "Request failed")}}
        }
    }
}
