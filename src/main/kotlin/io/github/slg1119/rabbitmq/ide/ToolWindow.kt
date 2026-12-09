package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.actionSystem.*
import com.intellij.openapi.project.Project
import com.intellij.openapi.startup.ProjectActivity
import com.intellij.openapi.wm.*
import com.intellij.ui.content.ContentFactory
import com.intellij.ui.jcef.JBCefApp
import com.intellij.util.Consumer
import kotlinx.coroutines.launch
import javax.swing.JLabel
import java.awt.event.MouseEvent

class RabbitToolWindowFactory:ToolWindowFactory{
    override fun init(toolWindow: ToolWindow) {
        toolWindow.stripeTitle = "Queue Visualizer"
        toolWindow.title = "Queue Visualizer"
    }

    override fun createToolWindowContent(project:Project,toolWindow:ToolWindow){
        val app=RabbitApp.get()
        app.host.project=project
        // From 2026.2 JCEF lives in the bundled "Web Browser (JCEF)" plugin: if it is disabled the class is missing entirely.
        if(!runCatching{JBCefApp.isSupported()}.getOrDefault(false)){
            toolWindow.contentManager.addContent(ContentFactory.getInstance().createContent(
                JLabel("JCEF is not available. Enable the bundled \"Web Browser (JCEF)\" plugin and restart the IDE."),"",false));return
        }
        val panel=JcefPanel(app, project)
        val content=ContentFactory.getInstance().createContent(panel.component,"",false)
        content.setDisposer(panel)
        toolWindow.contentManager.addContent(content)
    }
}
class StartupActivity:ProjectActivity{override suspend fun execute(project:Project){RabbitApp.get().host.project=project}}
class RefreshAction:AnAction(){override fun actionPerformed(e:AnActionEvent){val app=RabbitApp.get();app.scope.launch{app.service.poll()}}}
class ToggleAction:AnAction(){override fun actionPerformed(e:AnActionEvent){e.project?.let{ToolWindowManager.getInstance(it).getToolWindow("RabbitMQ")?.let{window->if(window.isVisible)window.hide() else window.show()}}}}
class RabbitStatusBarFactory:StatusBarWidgetFactory{
    override fun getId()="RabbitMQ"
    override fun getDisplayName()="Queue Visualizer"
    override fun createWidget(project:Project)=RabbitWidget(project)
}
class RabbitWidget(private val project:Project):StatusBarWidget,StatusBarWidget.TextPresentation{
    override fun ID()="RabbitMQ"
    override fun getPresentation():StatusBarWidget.WidgetPresentation=this
    override fun getText()=RabbitApp.get().host.state.text
    override fun getTooltipText()=RabbitApp.get().host.state.tooltip
    override fun getAlignment()=0.5f
    override fun getClickConsumer()=Consumer<MouseEvent>{ToolWindowManager.getInstance(project).getToolWindow("RabbitMQ")?.show()}
}
