package io.github.slg1119.rabbitmq.ide

import com.intellij.codeInsight.intention.IntentionAction
import com.intellij.openapi.components.Service
import com.intellij.openapi.components.service
import com.intellij.openapi.editor.Editor
import com.intellij.openapi.project.Project
import com.intellij.openapi.wm.ToolWindowManager
import com.intellij.psi.PsiFile
import kotlinx.serialization.json.*

enum class BrokerKind(val tab: String, val key: String) {
    QUEUE("queues", "queue"), EXCHANGE("exchanges", "exchange")
}

data class BrokerTarget(val kind: BrokerKind, val vhost: String, val name: String)

fun navigationPayload(target: BrokerTarget): JsonObject = buildJsonObject {
    put("tab", target.kind.tab)
    putJsonObject(target.kind.key) {
        put("vhost", target.vhost)
        put("name", target.name)
    }
}

/** Project-local, EDT-confined handoff; the latest navigation wins until the panel subscribes. */
@Service(Service.Level.PROJECT)
class BrokerNavigation(private val project: Project) {
    private var pending: JsonObject? = null
    private var receiver: ((JsonObject) -> Unit)? = null

    fun open(target: BrokerTarget) {
        val window = ToolWindowManager.getInstance(project).getToolWindow("RabbitMQ") ?: return
        pending = navigationPayload(target)
        window.activate(null)
        flush()
    }

    fun ready(receiver: (JsonObject) -> Unit) {
        this.receiver = receiver
        flush()
    }

    fun close(receiver: (JsonObject) -> Unit) {
        if (this.receiver === receiver) this.receiver = null
    }

    private fun flush() {
        val send = receiver ?: return
        val payload = pending ?: return
        pending = null
        send(payload)
    }
}

class ShowBrokerInPanelIntention : IntentionAction {
    override fun getText() = "Show RabbitMQ queue in panel"
    override fun getFamilyName() = text
    override fun startInWriteAction() = false

    override fun isAvailable(project: Project, editor: Editor?, file: PsiFile?): Boolean =
        editor != null && BrokerHints.get(project).targetAtCaret(editor) != null

    override fun invoke(project: Project, editor: Editor?, file: PsiFile?) {
        editor?.let { BrokerHints.get(project).targetAtCaret(it) }?.let {
            project.service<BrokerNavigation>().open(it)
        }
    }
}
