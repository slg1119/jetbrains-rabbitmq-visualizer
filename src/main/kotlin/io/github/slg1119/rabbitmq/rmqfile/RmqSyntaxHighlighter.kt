package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.openapi.editor.DefaultLanguageHighlighterColors
import com.intellij.openapi.editor.colors.TextAttributesKey
import com.intellij.openapi.fileTypes.SyntaxHighlighterBase
import com.intellij.openapi.fileTypes.SyntaxHighlighterFactory
import com.intellij.openapi.options.colors.AttributesDescriptor
import com.intellij.openapi.options.colors.ColorDescriptor
import com.intellij.openapi.options.colors.ColorSettingsPage
import com.intellij.openapi.project.Project
import com.intellij.openapi.vfs.VirtualFile
import com.intellij.psi.tree.IElementType

class RmqSyntaxHighlighter : SyntaxHighlighterBase() {
    override fun getHighlightingLexer() = RmqLexer()
    override fun getTokenHighlights(tokenType: IElementType) = pack(attributes[tokenType])

    companion object {
        private fun key(name: String, fallback: TextAttributesKey) =
            TextAttributesKey.createTextAttributesKey("RMQ_$name", fallback)

        private val attributes = linkedMapOf(
            RmqTokens.TITLE to key("TITLE", DefaultLanguageHighlighterColors.DOC_COMMENT),
            RmqTokens.COMMENT to key("COMMENT", DefaultLanguageHighlighterColors.LINE_COMMENT),
            RmqTokens.PUBLISH to key("PUBLISH", DefaultLanguageHighlighterColors.KEYWORD),
            RmqTokens.EXCHANGE to key("EXCHANGE", DefaultLanguageHighlighterColors.IDENTIFIER),
            RmqTokens.ROUTING_KEY to key("ROUTING_KEY", DefaultLanguageHighlighterColors.STRING),
            RmqTokens.HEADER to key("HEADER", DefaultLanguageHighlighterColors.INSTANCE_FIELD),
            RmqTokens.VARIABLE to key("VARIABLE", DefaultLanguageHighlighterColors.METADATA),
        )
        val descriptors = listOf("Request title", "Comment", "Publish keyword", "Exchange", "Routing key",
            "Header name", "Variable").zip(attributes.values).map { (name, key) -> AttributesDescriptor(name, key) }
    }
}

class RmqSyntaxHighlighterFactory : SyntaxHighlighterFactory() {
    override fun getSyntaxHighlighter(project: Project?, virtualFile: VirtualFile?) = RmqSyntaxHighlighter()
}

class RmqColorSettingsPage : ColorSettingsPage {
    override fun getIcon() = RmqFileType.INSTANCE.icon
    override fun getHighlighter() = RmqSyntaxHighlighter()
    override fun getDemoText() = """
        ### Order created
        # Example request
        PUBLISH orders order.created
        content_type: application/json
        x-trace-id: {{traceId}}

        {"orderId":"{{${'$'}uuid}}"}
    """.trimIndent()
    override fun getAdditionalHighlightingTagToDescriptorMap(): Map<String, TextAttributesKey>? = null
    override fun getAttributeDescriptors() = RmqSyntaxHighlighter.descriptors.toTypedArray()
    override fun getColorDescriptors(): Array<ColorDescriptor> = ColorDescriptor.EMPTY_ARRAY
    override fun getDisplayName() = "RabbitMQ Publish"
}
