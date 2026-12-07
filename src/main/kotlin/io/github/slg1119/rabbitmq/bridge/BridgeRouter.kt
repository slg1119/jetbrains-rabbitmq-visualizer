package io.github.slg1119.rabbitmq.bridge

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.serialization.json.*
import java.util.Base64
import java.util.Locale

val IDE_CAPABILITIES = listOf("navigate", "findUsages")

class BridgeRouter(
    private val service: RabbitService,
    private val colorScheme: () -> String = {"light"},
    private val findUsages: ((String) -> Unit)? = null,
    private val ready: (() -> Unit)? = null,
) {
    private fun ideRequest(method: String, params: JsonObject): JsonObject = when(method) {
        "ide.capabilities" -> buildJsonObject {
            put("capabilities", JsonArray((if (findUsages != null) IDE_CAPABILITIES else emptyList()).map(::JsonPrimitive)))
        }
        "ide.findUsages" -> {
            val find = findUsages ?: throw failure("not_found", "IDE search unavailable")
            find(text(params["name"], "name"))
            buildJsonObject {}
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
                "ide.capabilities", "ide.findUsages", "ide.ready" -> ideRequest(method, params)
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
