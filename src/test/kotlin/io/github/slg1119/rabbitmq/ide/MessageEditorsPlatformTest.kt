package io.github.slg1119.rabbitmq.ide

import com.intellij.diff.contents.DocumentContent
import com.intellij.openapi.fileEditor.FileDocumentManager
import com.intellij.openapi.fileEditor.FileEditorManager
import com.intellij.openapi.fileTypes.FileTypeManager
import com.intellij.openapi.fileTypes.PlainTextFileType
import com.intellij.openapi.fileTypes.UnknownFileType
import com.intellij.openapi.util.io.FileUtil
import com.intellij.testFramework.LightVirtualFile
import com.intellij.testFramework.PlatformTestUtil
import com.intellij.testFramework.fixtures.BasePlatformTestCase
import io.github.slg1119.rabbitmq.bridge.DiffMessages
import io.github.slg1119.rabbitmq.bridge.MessageText
import io.github.slg1119.rabbitmq.bridge.OpenMessage
import io.github.slg1119.rabbitmq.rmqfile.RmqFileType

class MessageEditorsPlatformTest : BasePlatformTestCase() {
    private val message = MessageText("jobs #1 job_1042", "{\n  \"id\": 1042\n}")
    private fun expectedType(language: String) = if (language == "text") PlainTextFileType.INSTANCE else
        FileTypeManager.getInstance().getFileTypeByExtension("json").let { if (it == UnknownFileType.INSTANCE) PlainTextFileType.INSTANCE else it }

    fun testOpenJsonMessage() = assertOpen("json", message)

    fun testOpenTextMessage() = assertOpen("text", MessageText("note", "fictional message"))

    fun testSaveRmqRefreshesAndOpensLocalFile() {
        val root = FileUtil.createTempDirectory("rabbitmq-save", null).toPath().toRealPath()
        val saved = MessageText("Order", "### Order\nPUBLISH (default) orders.created\nvhost: /\n\nhello")
        val manager = FileEditorManager.getInstance(project)
        try {
            val path = MessageEditors(project).saveRmqIn(root, saved)
            assertEquals("rabbitmq/messages/Order.rmq", path)
            PlatformTestUtil.dispatchAllEventsInIdeEventQueue()
            val file = manager.openFiles.single { it.isInLocalFileSystem && it.toNioPath() == root.resolve(path) }
            assertTrue(file.isInLocalFileSystem)
            assertTrue(file.isWritable)
            assertSame(RmqFileType.INSTANCE, file.fileType)
            assertEquals(saved.content, FileDocumentManager.getInstance().getDocument(file)!!.text)
        } finally {
            manager.openFiles.filter { it.isInLocalFileSystem && it.toNioPath().startsWith(root) }.forEach { manager.closeFile(it) }
            root.toFile().deleteRecursively()
        }
    }

    private fun assertOpen(language: String, text: MessageText) {
        MessageEditors(project).openMessage(OpenMessage(text, language))
        PlatformTestUtil.dispatchAllEventsInIdeEventQueue()
        val manager = FileEditorManager.getInstance(project)
        val file = manager.openFiles.single { it.name == text.title + if (language == "json") ".json" else ".txt" }
        try {
            assertTrue(file is LightVirtualFile)
            assertFalse(file.isWritable)
            assertFalse(file.isInLocalFileSystem)
            assertTrue(manager.isFileOpen(file))
            assertEquals(text.content, FileDocumentManager.getInstance().getDocument(file)!!.text)
            assertEquals(expectedType(language), file.fileType)
        } finally {
            manager.closeFile(file)
        }
    }

    fun testJsonDiff() = assertDiff("json")

    fun testTextDiff() = assertDiff("text")

    private fun assertDiff(language: String) {
        val left = message
        val right = MessageText("jobs #2", "{\n  \"id\": 1043\n}")
        val result = MessageEditors(project).buildDiffRequest(DiffMessages(left, right, language))
        assertEquals("Compare messages", result.title)
        assertEquals(listOf(left.title, right.title), result.contentTitles)
        assertEquals(listOf(left.content, right.content), result.contents.map { (it as DocumentContent).document.text })
        assertTrue(result.contents.all { it.contentType == expectedType(language) })
    }
}
