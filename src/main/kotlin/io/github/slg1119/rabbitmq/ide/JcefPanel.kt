package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.Disposable
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.components.service
import com.intellij.openapi.project.Project
import com.intellij.find.FindModel
import com.intellij.find.findInProject.FindInProjectManager
import com.intellij.openapi.util.Disposer
import com.intellij.ui.jcef.*
import io.github.slg1119.rabbitmq.bridge.BridgeRouter
import io.github.slg1119.rabbitmq.bridge.OpenMessage
import io.github.slg1119.rabbitmq.bridge.DiffMessages
import com.intellij.diff.DiffContentFactory
import com.intellij.diff.DiffManager
import com.intellij.diff.requests.SimpleDiffRequest
import com.intellij.openapi.fileEditor.FileEditorManager
import com.intellij.openapi.fileTypes.FileTypeManager
import com.intellij.openapi.fileTypes.PlainTextFileType
import com.intellij.openapi.fileTypes.UnknownFileType
import com.intellij.testFramework.LightVirtualFile
import io.github.slg1119.rabbitmq.core.RmqJson
import kotlinx.coroutines.launch
import kotlinx.serialization.json.*
import org.cef.browser.*
import org.cef.callback.CefCallback
import org.cef.handler.*
import org.cef.misc.*
import org.cef.network.*
import javax.swing.*
import java.net.URI

class JcefPanel(private val app:RabbitApp, private val project: Project):Disposable{
    private val origin="http://rmq-visualizer/"
    private val browser=JBCefBrowser()
    private val query=JBCefJSQuery.create(browser as com.intellij.ui.jcef.JBCefBrowserBase)
    private val navigation = project.service<BrokerNavigation>()
    private val router=BridgeRouter(app.service,::scheme, ::findUsages, ::panelReady, ::openMessage, ::diffMessages)
    val component=browser.component
    private val listener:(String,JsonElement)->Unit={channel,payload->
        if(channel=="theme") {
            val css=(payload as? JsonObject)?.get("css")
            if(css!=null) execute("Object.entries($css).forEach(([key,value])=>document.documentElement.style.setProperty(key,value));")
        }
        execute("window.__rmqEvent?.(${JsonPrimitive(channel)},$payload)")
    }
    private val navigate: (JsonObject) -> Unit = { payload ->
        listener("plugin", buildJsonObject { put("event", "rmq.navigate"); put("payload", payload) })
    }
    private fun panelReady() {
        ApplicationManager.getApplication().invokeLater {
            if (!project.isDisposed && !browser.isDisposed) navigation.ready(navigate)
        }
    }
    private fun findUsages(name: String) {
        ApplicationManager.getApplication().invokeLater {
            if (project.isDisposed) return@invokeLater
            val model = FindModel().apply {
                stringToFind = name
                isCaseSensitive = true
                isRegularExpressions = false
                isWholeWordsOnly = false
                isMultipleFiles = true
                isProjectScope = true
                isFindAll = true
            }
            FindInProjectManager.getInstance(project).startFindInProject(model)
        }
    }
    private fun messageFileType(extension: String) = FileTypeManager.getInstance().getFileTypeByExtension(extension)
        .let { if (it == UnknownFileType.INSTANCE) PlainTextFileType.INSTANCE else it }
    private fun openMessage(request: OpenMessage) {
        ApplicationManager.getApplication().invokeLater {
            if (project.isDisposed) return@invokeLater
            val extension = if (request.language == "json") "json" else "txt"
            val type = messageFileType(extension)
            val file = LightVirtualFile(messageFileName(request.message.title, extension), type, request.message.content)
            file.isWritable = false
            FileEditorManager.getInstance(project).openFile(file, true)
        }
    }
    private fun diffMessages(request: DiffMessages) {
        ApplicationManager.getApplication().invokeLater {
            if (project.isDisposed) return@invokeLater
            val type = messageFileType(if (request.language == "json") "json" else "txt")
            val factory = DiffContentFactory.getInstance()
            DiffManager.getInstance().showDiff(project, SimpleDiffRequest("Compare messages",
                factory.create(request.left.content, type), factory.create(request.right.content, type),
                request.left.title, request.right.title))
        }
    }
    private fun execute(js:String){if(!browser.isDisposed)browser.cefBrowser.executeJavaScript(js,origin,0)}
    init{
        query.addHandler{raw->
            app.scope.launch{
                val message=runCatching{RmqJson.parseToJsonElement(raw).jsonObject}.getOrNull()?:return@launch
                val id=message["id"]?.jsonPrimitive?.intOrNull?:return@launch
                val result=router.dispatch(message["method"]?.jsonPrimitive?.contentOrNull.orEmpty(),message["params"] as? JsonObject?:JsonObject(emptyMap()))
                val ok=result["ok"]==JsonPrimitive(true)
                execute("window.__rmqReply?.($id,$ok,${result[if(ok)"value" else "error"]?:JsonNull})")
            }
            null
        }
        browser.jbCefClient.addRequestHandler(object:CefRequestHandlerAdapter(){
            override fun onBeforeBrowse(b:CefBrowser,f:CefFrame,r:CefRequest,userGesture:Boolean,isRedirect:Boolean)=!r.url.startsWith(origin)
            override fun getResourceRequestHandler(b:CefBrowser,f:CefFrame,r:CefRequest,isNavigation:Boolean,isDownload:Boolean,requestInitiator:String,disableDefaultHandling:BoolRef):CefResourceRequestHandler{
                disableDefaultHandling.set(true)
                return object:CefResourceRequestHandlerAdapter(){
                    override fun getResourceHandler(b:CefBrowser,f:CefFrame,r:CefRequest):CefResourceHandler {
                        val path=runCatching{URI.create(r.url).path.removePrefix("/").ifEmpty{"index.html"}}.getOrDefault("")
                        val valid=r.url.startsWith(origin)&&path.matches(Regex("[A-Za-z0-9_.-]+"))&&!path.contains("..")
                        var content=if(valid)javaClass.getResourceAsStream("/webview/$path")?.use{it.readBytes()} else null
                        if(path=="index.html"&&content!=null){
                            val script="<script>"+themeScript()+"window.__rmqSend=function(message){"+query.inject("message")+";};</script>"
                            content=content.toString(Charsets.UTF_8).replace("<script type=\"module\"",script+"<script type=\"module\"").toByteArray()
                        }
                        return Resource(content,when(path.substringAfterLast('.')){"js"->"text/javascript";"css"->"text/css";"html"->"text/html";else->"application/octet-stream"})
                    }
                }
            }
        },browser.cefBrowser)
        app.host.events.add(listener)
        browser.loadURL(origin)
    }
    override fun dispose(){navigation.close(navigate);app.host.events.remove(listener);query.dispose();browser.dispose()}
}
private class Resource(private val data:ByteArray?,private val mime:String):CefResourceHandlerAdapter(){
    private var offset=0
    override fun processRequest(request:CefRequest,callback:CefCallback):Boolean{callback.Continue();return true}
    override fun getResponseHeaders(response:CefResponse,responseLength:IntRef,redirectUrl:StringRef){
        response.status=if(data==null)404 else 200;response.mimeType=mime;responseLength.set(data?.size?:0)
        response.setHeaderByName("Content-Security-Policy","default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'none'; object-src 'none'; frame-src 'none'",true)
    }
    override fun readResponse(dataOut:ByteArray,bytesToRead:Int,bytesRead:IntRef,callback:CefCallback):Boolean{
        val source=data?:return false
        val count=minOf(bytesToRead,source.size-offset)
        if(count<=0){bytesRead.set(0);return false}
        source.copyInto(dataOut,0,offset,offset+count);offset+=count;bytesRead.set(count);return true
    }
}
