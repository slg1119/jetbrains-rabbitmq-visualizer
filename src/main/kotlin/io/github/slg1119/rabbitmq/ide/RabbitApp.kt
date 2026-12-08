package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.Disposable
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.components.service
import com.intellij.openapi.project.Project
import com.intellij.openapi.project.ProjectManager
import com.intellij.openapi.wm.WindowManager
import com.intellij.openapi.diagnostic.Logger
import com.intellij.ide.BrowserUtil
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.ui.JBColor
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.JdkHttpTransport
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.awt.KeyboardFocusManager
import javax.swing.JFileChooser
import javax.swing.SwingUtilities
import kotlin.coroutines.resume

class RabbitApp:Disposable {
    val scope=CoroutineScope(SupervisorJob()+Dispatchers.Default)
    val host=IdeHost()
    val service=RabbitService(host,JdkHttpTransport(),scope)
    init {
        ThemeSync(host, this)
        // A light IDE test may instantiate this service, but must never start broker polling.
        if (!ApplicationManager.getApplication().isUnitTestMode) service.start()
    }
    override fun dispose(){service.stop();host.close();scope.cancel()}
    companion object{fun get()=ApplicationManager.getApplication().getService(RabbitApp::class.java)}
}
class IdeHost:Host{
    override val settings=service<RabbitSettings>()
    override val storage=service<IdeStorage>()
    override val secrets=IdeSecrets()
    val events=CopyOnWriteArrayList<(String,JsonElement)->Unit>()
    private val workspaceListeners=CopyOnWriteArrayList<()->Unit>()
    @Volatile var project:Project?=null
    @Volatile var state=StatusBarState("RabbitMQ…","neutral","Connecting")
    private val focusManager=KeyboardFocusManager.getCurrentKeyboardFocusManager()
    private val focusListener=java.beans.PropertyChangeListener{
        val window=focusManager.activeWindow
        val next=ProjectManager.getInstance().openProjects.firstOrNull{WindowManager.getInstance().getFrame(it)==window}
        if(next!=null&&next!=project){project=next;workspaceListeners.forEach{it()}}
    }
    private val storageSub=storage.onDidChange{key->broadcast("storage",buildJsonObject{put("key",key)})}
    private val settingsSub=settings.onDidChange{key->broadcast("settings",buildJsonObject{put("key",key)})}
    init{focusManager.addPropertyChangeListener("activeWindow",focusListener)}
    fun close(){storageSub.close();settingsSub.close();focusManager.removePropertyChangeListener("activeWindow",focusListener)}
    fun broadcast(channel:String,payload:JsonElement){events.forEach{it(channel,payload)}}
    override fun emit(event:String,payload:JsonElement)=broadcast("plugin",buildJsonObject{put("event",event);put("payload",payload)})
    override fun statusBar(state:StatusBarState){
        this.state=state
        ApplicationManager.getApplication().invokeLater{ProjectManager.getInstance().openProjects.forEach{WindowManager.getInstance().getStatusBar(it)?.updateWidget("RabbitMQ")}}
    }
    override fun notify(title:String,body:String){NotificationGroupManager.getInstance().getNotificationGroup("RabbitMQ Visualizer").createNotification(title,body,NotificationType.WARNING).notify(project)}
    override fun log(message:String){Logger.getInstance(IdeHost::class.java).info(message)}
    override fun workspaceRoot():Path?=project?.basePath?.let{Path.of(it)}
    override fun onWorkspaceChanged(listener:()->Unit):AutoCloseable{workspaceListeners.add(listener);return AutoCloseable{workspaceListeners.remove(listener)}}
    override suspend fun saveFile(suggestedName:String,mimeType:String,data:ByteArray):String {
        val selected=kotlin.coroutines.suspendCoroutine<java.io.File?>{continuation->
            SwingUtilities.invokeLater {
                val chooser=JFileChooser();chooser.selectedFile=java.io.File(suggestedName.substringAfterLast('/'))
                continuation.resume(if(chooser.showSaveDialog(null)==JFileChooser.APPROVE_OPTION)chooser.selectedFile else null)
            }
        }?:return "cancelled"
        withContext(Dispatchers.IO){selected.writeBytes(data)}
        return "saved"
    }
    override fun openExternal(url:String):Boolean{BrowserUtil.browse(url);return true}
}
fun scheme()=if(JBColor.isBright())"light" else "dark"
