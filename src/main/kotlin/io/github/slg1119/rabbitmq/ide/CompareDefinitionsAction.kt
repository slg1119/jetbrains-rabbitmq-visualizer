package io.github.slg1119.rabbitmq.ide

import com.intellij.diff.DiffContentFactory
import com.intellij.diff.DiffManager
import com.intellij.diff.requests.SimpleDiffRequest
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.openapi.actionSystem.*
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.fileEditor.FileDocumentManager
import com.intellij.openapi.fileTypes.FileTypeManager
import com.intellij.openapi.project.Project
import com.intellij.openapi.vfs.VirtualFile
import com.intellij.openapi.vfs.VfsUtilCore
import io.github.slg1119.rabbitmq.broker.requireCapability
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.client.ApiError
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonObject

class CompareDefinitionsAction : AnAction() {
    override fun getActionUpdateThread() = ActionUpdateThread.BGT

    private fun definitions(file: VirtualFile?): JsonObject? {
        if (file == null || !file.isValid || file.isDirectory || file.extension != "json") return null
        val text = FileDocumentManager.getInstance().getCachedDocument(file)?.text ?: VfsUtilCore.loadText(file)
        val json = parseStrictJson(text) as? JsonObject ?: return null
        return json.takeIf { it.keys.any { name -> name in setOf("queues", "exchanges", "bindings") } }
    }

    override fun update(e: AnActionEvent) {
        e.presentation.isEnabledAndVisible = e.project != null &&
            runCatching { definitions(e.getData(CommonDataKeys.VIRTUAL_FILE)) != null }.getOrDefault(false)
    }

    override fun actionPerformed(e: AnActionEvent) {
        val project = e.project ?: return
        val file = e.getData(CommonDataKeys.VIRTUAL_FILE) ?: return
        val app = RabbitApp.get()
        app.scope.launch {
            try {
                val input = com.intellij.openapi.application.ReadAction.compute<JsonObject?, RuntimeException> { definitions(file) }
                    ?: return@launch notify(project, "Choose a JSON definitions file.", NotificationType.ERROR)
                val connection = app.service.connection()
                requireCapability(connection.provider, { it.definitions }, "Definitions")
                val broker = app.service.client.getDefinitions(connection.config, connection.password) as? JsonObject
                    ?: return@launch notify(project, "The broker did not return definitions.", NotificationType.ERROR)
                val fileText = formatDefinitions(input)
                val brokerText = formatDefinitions(broker)
                val summary = summarizeDefinitionsDiff(diffDefinitions(input, broker))
                ApplicationManager.getApplication().invokeLater {
                    if (project.isDisposed) return@invokeLater
                    val factory = DiffContentFactory.getInstance()
                    val json = FileTypeManager.getInstance().getFileTypeByExtension("json")
                    val request = SimpleDiffRequest(
                        "RabbitMQ Definitions", factory.create(fileText, json), factory.create(brokerText, json),
                        "File (normalized)", "Broker (normalized)",
                    )
                    DiffManager.getInstance().showDiff(project, request)
                    notify(project, summary, NotificationType.INFORMATION)
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val message = (e as? RpcError)?.message ?: when ((e as? ApiError)?.status) {
                    401, 403 -> "The broker refused access to its definitions."
                    404 -> "The broker does not provide a definitions endpoint."
                    else -> "Could not compare definitions. Check the file and active broker connection."
                }
                notify(project, message, NotificationType.ERROR)
            }
        }
    }

    private fun notify(project: Project, message: String, type: NotificationType) {
        ApplicationManager.getApplication().invokeLater {
            if (!project.isDisposed) NotificationGroupManager.getInstance().getNotificationGroup("RabbitMQ Visualizer")
                .createNotification("RabbitMQ Definitions", message, type).notify(project)
        }
    }
}
