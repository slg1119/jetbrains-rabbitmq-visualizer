package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.openapi.components.service
import com.intellij.openapi.fileEditor.FileEditor
import com.intellij.openapi.project.Project
import com.intellij.openapi.vfs.VirtualFile
import com.intellij.ui.EditorNotificationPanel
import com.intellij.ui.EditorNotificationProvider
import com.intellij.ui.EditorNotifications
import com.intellij.openapi.ui.ComboBox
import io.github.slg1119.rabbitmq.domain.DEFAULT_PROFILE_NAME
import io.github.slg1119.rabbitmq.ide.RabbitApp
import io.github.slg1119.rabbitmq.service.ProfileConnectionSource
import kotlinx.coroutines.runBlocking
import java.awt.BorderLayout
import java.nio.file.Path
import java.util.function.Function
import javax.swing.JComponent

class RmqEnvironmentBar : EditorNotificationProvider {
    override fun collectNotificationData(project: Project, file: VirtualFile): Function<FileEditor, JComponent?>? {
        if (file.fileType != RmqFileType.INSTANCE) return null
        val loaded = RmqEnvironmentLoader.load(project.basePath?.let(Path::of))
        val source = RabbitApp.get().service.connections as? ProfileConnectionSource
        val profileName = runBlocking { source?.active()?.resolved?.profile?.name } ?: DEFAULT_PROFILE_NAME
        return Function {
            val state = project.service<RmqEnvironmentState>()
            val panel = EditorNotificationPanel()
            panel.text = "Profile: $profileName" + (loaded.error?.let { " — $it" } ?: "")
            val choices = listOf<String?>(null) + loaded.environments.keys.sorted()
            val combo = ComboBox(choices.map { it ?: "No environment" }.toTypedArray())
            combo.selectedIndex = choices.indexOf(state.environment).coerceAtLeast(0)
            combo.isEnabled = loaded.error == null
            combo.addActionListener {
                val selected = choices.getOrNull(combo.selectedIndex)
                if (selected != state.environment) {
                    state.environment = selected
                    EditorNotifications.getInstance(project).updateAllNotifications()
                }
            }
            panel.add(combo, BorderLayout.EAST)
            panel
        }
    }
}
