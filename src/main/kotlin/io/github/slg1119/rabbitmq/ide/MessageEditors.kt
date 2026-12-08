package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.project.Project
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

class MessageEditors(private val project: Project) {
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
