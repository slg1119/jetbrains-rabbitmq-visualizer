package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.execution.lineMarker.RunLineMarkerContributor
import com.intellij.icons.AllIcons
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.openapi.actionSystem.ActionUpdateThread
import com.intellij.openapi.actionSystem.AnAction
import com.intellij.openapi.actionSystem.AnActionEvent
import com.intellij.openapi.actionSystem.CommonDataKeys
import com.intellij.openapi.components.service
import com.intellij.openapi.fileEditor.FileDocumentManager
import com.intellij.openapi.project.Project
import com.intellij.psi.PsiDocumentManager
import com.intellij.psi.PsiElement
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.handlers.publishMessages
import io.github.slg1119.rabbitmq.ide.RabbitApp
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.launch
import kotlinx.serialization.json.*
import java.nio.file.Path

/** Sends one publish request in the panel's `rmq.publish` shape; answers `{sent, routed, unrouted}`. */
fun interface RmqPublisher { suspend fun publish(input: JsonObject): JsonObject }

/** The request whose PUBLISH line is [line] (1-based), or the last one starting above it. */
fun requestAt(requests: List<RmqRequest>, line: Int): RmqRequest? = requests.lastOrNull { it.line <= line }

/** Fills {{variables}} in every field of [request]; unknown names throw [RmqParseException]. */
fun RmqRequest.resolved(environment: Map<String, String>): RmqRequest {
    fun r(text: String) = RmqVariables.resolve(text, environment, line)
    return copy(
        exchange = r(exchange), routingKey = r(routingKey), vhost = vhost?.let(::r),
        properties = properties.mapValues { r(it.value) }, headers = headers.mapValues { r(it.value) }, body = r(body),
    )
}

/** One line for the result balloon. */
fun describe(request: RmqRequest, answer: JsonObject): String {
    val sent = answer["sent"]?.jsonPrimitive?.intOrNull ?: 0
    val routed = answer["routed"]?.jsonPrimitive?.intOrNull ?: 0
    val target = "${request.exchange.ifEmpty { "(default)" }} / ${request.routingKey.ifEmpty { "(no key)" }}"
    val times = if (sent > 1) " ×$sent" else ""
    val route = when {
        routed == sent -> "routed"
        routed == 0 -> "not routed (no binding matched)"
        else -> "$routed of $sent routed"
    }
    return "Published to $target$times — $route"
}

/** Runs [requests] in order and stops at the first failure. Returns the result lines and the error, if any. */
suspend fun runRequests(requests: List<RmqRequest>, environment: Map<String, String>, profileVhost: String, publisher: RmqPublisher): Pair<List<String>, String?> {
    val lines = mutableListOf<String>()
    for (request in requests) {
        try {
            val ready = request.resolved(environment)
            lines += describe(ready, publisher.publish(ready.toPublish(profileVhost)))
        } catch (e: CancellationException) {
            throw e
        } catch (e: RmqParseException) {
            return lines to (e.message ?: "Line ${request.line}: invalid request.")
        } catch (e: RpcError) {
            return lines to "Line ${request.line}: ${e.message}"
        } catch (e: Exception) {
            return lines to "Line ${request.line}: ${e.message ?: e.javaClass.simpleName}"
        }
    }
    return lines to null
}

/** Parses the file, picks the environment and sends the chosen requests on the plugin's scope. */
object RmqRun {
    fun run(project: Project, text: String, line: Int?) {
        val requests = try { RmqParser.parse(text) } catch (e: RmqParseException) { notify(project, e.message ?: "Invalid file.", true); return }
        val chosen = if (line == null) requests else listOfNotNull(requestAt(requests, line))
        if (chosen.isEmpty()) { notify(project, "No PUBLISH request found.", true); return }
        val loaded = RmqEnvironmentLoader.load(project.basePath?.let { Path.of(it) })
        if (loaded.error != null) { notify(project, loaded.error, true); return }
        val name = project.service<RmqEnvironmentState>().environment
        val environment = name?.let { loaded.environments[it] }.orEmpty()
        val app = RabbitApp.get()
        val profileVhost = app.host.settings.get("vhost")?.jsonPrimitive?.contentOrNull.orEmpty().ifEmpty { "/" }
        app.scope.launch {
            val (lines, error) = runRequests(chosen, environment, profileVhost) { publishMessages(app.service, it) }
            val body = (lines + listOfNotNull(error)).joinToString("<br>") { it.replace("&", "&amp;").replace("<", "&lt;") }
            notify(project, body, error != null)
        }
    }

    private fun notify(project: Project, body: String, error: Boolean) {
        NotificationGroupManager.getInstance().getNotificationGroup("RabbitMQ Visualizer")
            .createNotification("RabbitMQ publish", body, if (error) NotificationType.ERROR else NotificationType.INFORMATION)
            .notify(project)
    }
}

/** ▶ next to each PUBLISH line. */
class RmqRunLineMarker : RunLineMarkerContributor() {
    override fun getInfo(element: PsiElement): Info? {
        if (element.node?.elementType != RmqTokens.PUBLISH) return null
        val action = object : AnAction("Publish This Message", null, AllIcons.Actions.Execute) {
            override fun actionPerformed(e: AnActionEvent) {
                val file = element.containingFile ?: return
                val document = PsiDocumentManager.getInstance(file.project).getDocument(file) ?: return
                FileDocumentManager.getInstance().saveDocument(document)
                RmqRun.run(file.project, document.text, document.getLineNumber(element.textRange.startOffset) + 1)
            }
        }
        return Info(AllIcons.Actions.Execute, arrayOf(action)) { "Publish this message" }
    }
}

/** Editor context menu: send every request in the file. */
class RmqPublishAllAction : AnAction("Publish All Requests in File") {
    override fun getActionUpdateThread() = ActionUpdateThread.BGT
    override fun update(e: AnActionEvent) {
        e.presentation.isEnabledAndVisible = e.getData(CommonDataKeys.VIRTUAL_FILE)?.extension == "rmq" && e.project != null
    }
    override fun actionPerformed(e: AnActionEvent) {
        val project = e.project ?: return
        val editor = e.getData(CommonDataKeys.EDITOR) ?: return
        RmqRun.run(project, editor.document.text, null)
    }
}
