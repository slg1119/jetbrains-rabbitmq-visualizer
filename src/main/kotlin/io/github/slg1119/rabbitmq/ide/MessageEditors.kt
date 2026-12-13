package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.project.Project
import io.github.slg1119.rabbitmq.bridge.OpenMessage
import io.github.slg1119.rabbitmq.bridge.MessageText
import io.github.slg1119.rabbitmq.bridge.DiffMessages
import com.intellij.diff.DiffContentFactory
import com.intellij.diff.DiffManager
import com.intellij.diff.requests.SimpleDiffRequest
import com.intellij.openapi.fileEditor.FileEditorManager
import com.intellij.openapi.fileTypes.FileTypeManager
import com.intellij.openapi.fileTypes.PlainTextFileType
import com.intellij.openapi.fileTypes.UnknownFileType
import com.intellij.openapi.vfs.LocalFileSystem
import com.intellij.testFramework.LightVirtualFile
import io.github.slg1119.rabbitmq.core.failure
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.nio.file.Path

class MessageEditors(private val project: Project) {
    suspend fun saveRmq(message: MessageText): String = withContext(Dispatchers.IO) {
        val root = project.basePath?.takeUnless { project.isDisposed }?.let { Path.of(it) }
            ?: throw failure("action_failed", "Open a project with a local directory to save an .rmq file.")
        saveRmqIn(root, message)
    }

    internal fun saveRmqIn(root: Path, message: MessageText): String {
        val path = writeRmqFile(root, message)
        val file = LocalFileSystem.getInstance().refreshAndFindFileByNioFile(path)
            ?: throw failure("action_failed", "The .rmq file was saved but could not be opened.")
        ApplicationManager.getApplication().invokeLater {
            if (!project.isDisposed && file.isValid) FileEditorManager.getInstance(project).openFile(file, true)
        }
        return root.relativize(path).joinToString("/")
    }

    private fun messageFileType(extension: String) = FileTypeManager.getInstance().getFileTypeByExtension(extension)
        .let { if (it == UnknownFileType.INSTANCE) PlainTextFileType.INSTANCE else it }
    fun openMessage(request: OpenMessage) {
        ApplicationManager.getApplication().invokeLater {
            if (project.isDisposed) return@invokeLater
            val extension = if (request.language == "json") "json" else "txt"
            val type = messageFileType(extension)
            val file = LightVirtualFile(messageFileName(request.message.title, extension), type, request.message.content)
            file.isWritable = false
            FileEditorManager.getInstance(project).openFile(file, true)
        }
    }
    fun diffMessages(request: DiffMessages) {
        ApplicationManager.getApplication().invokeLater {
            if (project.isDisposed) return@invokeLater
            DiffManager.getInstance().showDiff(project, buildDiffRequest(request))
        }
    }

    fun buildDiffRequest(request: DiffMessages): SimpleDiffRequest {
        val type = messageFileType(if (request.language == "json") "json" else "txt")
        val factory = DiffContentFactory.getInstance()
        return SimpleDiffRequest("Compare messages",
            factory.create(request.left.content, type), factory.create(request.right.content, type),
            request.left.title, request.right.title)
    }
}
