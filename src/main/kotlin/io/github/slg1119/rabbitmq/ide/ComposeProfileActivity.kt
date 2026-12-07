package io.github.slg1119.rabbitmq.ide

import com.intellij.notification.NotificationAction
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.components.PersistentStateComponent
import com.intellij.openapi.components.State
import com.intellij.openapi.components.Storage
import com.intellij.openapi.components.StoragePathMacros
import com.intellij.openapi.components.service
import com.intellij.openapi.fileEditor.OpenFileDescriptor
import com.intellij.openapi.project.Project
import com.intellij.openapi.startup.ProjectActivity
import com.intellij.openapi.vfs.LocalFileSystem
import io.github.slg1119.rabbitmq.service.ProfileConnectionSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.nio.file.Files
import java.nio.file.Path

@State(name = "RabbitMQComposeProfile", storages = [Storage(StoragePathMacros.WORKSPACE_FILE)])
class ComposeProfileState : PersistentStateComponent<ComposeProfileState.Settings> {
    class Settings { var dontAsk: Boolean = false }
    private var settings = Settings()
    var dontAsk: Boolean
        get() = settings.dontAsk
        set(value) { settings.dontAsk = value }
    override fun getState() = settings
    override fun loadState(state: Settings) { settings = state }
}

class ComposeProfileActivity : ProjectActivity {
    override suspend fun execute(project: Project) {
        val state = project.service<ComposeProfileState>()
        if (state.dontAsk) return
        val root = project.basePath?.let(Path::of) ?: return
        val compose = withContext(Dispatchers.IO) {
            ComposeDetect.FILE_NAMES.asSequence().map { root.resolve(it) }.firstOrNull { Files.isRegularFile(it) }
                ?.let { path ->
                    try { path to ComposeDetect.parse(Files.readString(path)) }
                    catch (_: Exception) { null }
                }
        } ?: return
        val app = RabbitApp.get()
        val source = app.service.connections as? ProfileConnectionSource ?: return
        val (path, services) = compose
        val candidate = services.firstOrNull { it.managementEnabled && it.managementPort != null && !alreadyConfigured(app, source, url(it)) }
            ?: return
        ApplicationManager.getApplication().invokeLater {
            if (!project.isDisposed && !state.dontAsk) showOffer(project, state, app, source, path, candidate)
        }
    }

    private fun url(service: ComposeRabbitService) = "http://localhost:${service.managementPort}"

    private suspend fun alreadyConfigured(app: RabbitApp, source: ProfileConnectionSource, url: String): Boolean {
        val configured = (app.host.settings.get("url") as? JsonPrimitive)?.content
        return configured?.trimEnd('/') == url ||
            source.stored().profiles.any { it.url.trimEnd('/') == url } ||
            source.detected()?.profile?.url?.trimEnd('/') == url
    }

    private fun showOffer(
        project: Project, state: ComposeProfileState, app: RabbitApp, source: ProfileConnectionSource,
        path: Path, candidate: ComposeRabbitService,
    ) {
        val notification = NotificationGroupManager.getInstance().getNotificationGroup("RabbitMQ Visualizer")
            .createNotification(
                "RabbitMQ service found",
                "RabbitMQ service \"${candidate.name}\" found in ${path.fileName}",
                NotificationType.INFORMATION,
            )
        notification.addAction(NotificationAction.createSimple("Add profile") {
            notification.expire()
            app.scope.launch {
                if (project.isDisposed || alreadyConfigured(app, source, url(candidate))) return@launch
                try {
                    val input = buildJsonObject {
                        put("name", "compose: ${candidate.name}")
                        put("url", url(candidate))
                        put("username", candidate.username ?: "guest")
                        put("vhost", candidate.vhost ?: "/")
                        put("password", candidate.password ?: "guest")
                    }
                    app.service.registry.dispatch("rmq.profiles.save", input)
                    notify(project, "Compose profile added.", NotificationType.INFORMATION)
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    notify(project, "Could not add the Compose profile. Check the profile settings.", NotificationType.ERROR)
                }
            }
        })
        notification.addAction(NotificationAction.createSimple("Don't ask for this project") {
            state.dontAsk = true
            notification.expire()
        })
        notification.addAction(NotificationAction.createSimple("Open compose file") {
            LocalFileSystem.getInstance().findFileByNioFile(path)?.let {
                OpenFileDescriptor(project, it, candidate.line - 1, 0).navigate(true)
            }
        })
        notification.notify(project)
    }

    private fun notify(project: Project, text: String, type: NotificationType) {
        ApplicationManager.getApplication().invokeLater {
            if (!project.isDisposed) NotificationGroupManager.getInstance().getNotificationGroup("RabbitMQ Visualizer")
                .createNotification("RabbitMQ Compose", text, type).notify(project)
        }
    }
}
