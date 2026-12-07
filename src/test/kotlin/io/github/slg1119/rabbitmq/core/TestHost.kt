package io.github.slg1119.rabbitmq.core

import kotlinx.serialization.json.*
import java.nio.file.Path
class TestHost:Host{
    val emits=mutableListOf<Pair<String,JsonElement>>()
    val statuses=mutableListOf<StatusBarState>()
    val notifications=mutableListOf<Pair<String,String>>()
    val logs=mutableListOf<String>()
    val files=mutableListOf<Triple<String,String,ByteArray>>()
    val opened=mutableListOf<String>()
    private val workspaceListeners=mutableListOf<()->Unit>()
    var workspace:Path?=null
        set(value){if(field!=value){field=value;workspaceListeners.toList().forEach{it()}}}
    private val values=linkedMapOf<String,JsonElement>()
    private val settingsMap=RmqJson.encodeToJsonElement(Config.serializer(),DEFAULT_CONFIG).jsonObject.toMutableMap()
    private val secretMap=mutableMapOf<String,String>()
    var secretReads=0
    private val storageListeners=mutableListOf<(String)->Unit>()
    private val settingsListeners=mutableListOf<(String)->Unit>()
    override val storage=object:KeyValueStore{
        override suspend fun get(key:String)=values[key]
        override suspend fun set(key:String,value:JsonElement){values[key]=value;storageListeners.toList().forEach{it(key)}}
        override suspend fun delete(key:String){values.remove(key);storageListeners.toList().forEach{it(key)}}
        override suspend fun keys()=values.keys.toList()
        override fun onDidChange(listener:(String)->Unit):AutoCloseable{storageListeners.add(listener);return AutoCloseable{storageListeners.remove(listener)}}
    }
    override val settings=object:SettingsStore{
        override fun all()=JsonObject(settingsMap.toMap())
        override fun get(key:String)=settingsMap[key]
        override fun set(key:String,value:JsonElement){settingsMap[key]=value;settingsListeners.toList().forEach{it(key)}}
        override fun onDidChange(listener:(String)->Unit):AutoCloseable{settingsListeners.add(listener);return AutoCloseable{settingsListeners.remove(listener)}}
    }
    override val secrets=object:SecretStore{
        override suspend fun get(key:String):String?{secretReads++;return secretMap[key]}
        override suspend fun set(key:String,value:String){secretMap[key]=value}
        override suspend fun delete(key:String){secretMap.remove(key)}
    }
    override fun emit(event:String,payload:JsonElement){emits.add(event to payload)}
    override fun statusBar(state:StatusBarState){statuses.add(state)}
    override fun notify(title:String,body:String){notifications.add(title to body)}
    override fun log(message:String){logs.add(message)}
    override fun workspaceRoot()=workspace
    override fun onWorkspaceChanged(listener:()->Unit):AutoCloseable{workspaceListeners.add(listener);return AutoCloseable{workspaceListeners.remove(listener)}}
    override suspend fun saveFile(suggestedName:String,mimeType:String,data:ByteArray):String{files.add(Triple(suggestedName,mimeType,data));return "saved"}
    override fun openExternal(url:String):Boolean{opened.add(url);return true}
}
