package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.components.*
import com.intellij.credentialStore.CredentialAttributes
import com.intellij.credentialStore.Credentials
import com.intellij.credentialStore.generateServiceName
import com.intellij.ide.passwordSafe.PasswordSafe
import io.github.slg1119.rabbitmq.core.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.*
import java.util.concurrent.CopyOnWriteArrayList

class StoreState { var values: MutableMap<String,String> = linkedMapOf() }
@Service(Service.Level.APP)
@State(name="RabbitSettings", storages=[Storage("rabbitmq-visualizer.xml")])
class RabbitSettings:PersistentStateComponent<StoreState>,SettingsStore {
    private var state=StoreState()
    private val listeners=CopyOnWriteArrayList<(String)->Unit>()
    override fun getState()=state
    override fun loadState(state:StoreState){this.state=state}
    override fun all():JsonObject = synchronized(this){
        JsonObject(defaultSettings()+state.values.mapNotNull{(k,v)->runCatching{k to RmqJson.parseToJsonElement(v)}.getOrNull()}.toMap())
    }
    override fun get(key:String)=all()[key]
    override fun set(key:String,value:JsonElement){
        require(key in defaultSettings())
        synchronized(this){state.values[key]=value.toString()}
        listeners.forEach{it(key)}
    }
    override fun onDidChange(listener:(String)->Unit):AutoCloseable {listeners.add(listener);return AutoCloseable{listeners.remove(listener)}}
}
fun defaultSettings()=RmqJson.encodeToJsonElement(Config.serializer(),DEFAULT_CONFIG).jsonObject+mapOf(
    "flowSeconds" to JsonPrimitive(2),"readOnly" to JsonPrimitive(false),"autoDetectEnv" to JsonPrimitive(true),"mcpAllowWrites" to JsonPrimitive(false),"mcpPort" to JsonPrimitive(15691),"editorHints" to JsonPrimitive(true))
@Service(Service.Level.APP)
@State(name="RabbitStorage",storages=[Storage("rabbitmq-visualizer-storage.xml")])
class IdeStorage:PersistentStateComponent<StoreState>,KeyValueStore{
    private var state=StoreState()
    private val listeners=CopyOnWriteArrayList<(String)->Unit>()
    override fun getState()=state
    override fun loadState(state:StoreState){this.state=state}
    override suspend fun get(key:String):JsonElement?=synchronized(this){state.values[key]?.let{RmqJson.parseToJsonElement(it)}}
    override suspend fun set(key:String,value:JsonElement){synchronized(this){state.values[key]=value.toString()};listeners.forEach{it(key)}}
    override suspend fun delete(key:String){synchronized(this){state.values.remove(key)};listeners.forEach{it(key)}}
    override suspend fun keys():List<String> =synchronized(this){state.values.keys.toList()}
    override fun onDidChange(listener:(String)->Unit):AutoCloseable {listeners.add(listener);return AutoCloseable{listeners.remove(listener)}}
}
class IdeSecrets:SecretStore{
    private fun attributes(key:String)=CredentialAttributes(generateServiceName("RabbitMQ Visualizer",key))
    override suspend fun get(key:String):String?=withContext(Dispatchers.IO){PasswordSafe.instance.get(attributes(key))?.getPasswordAsString()}
    override suspend fun set(key:String,value:String)=withContext(Dispatchers.IO){PasswordSafe.instance.set(attributes(key),Credentials(key,value))}
    override suspend fun delete(key:String)=withContext(Dispatchers.IO){PasswordSafe.instance.set(attributes(key),null)}
}
