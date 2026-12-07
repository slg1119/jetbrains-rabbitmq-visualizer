package io.github.slg1119.rabbitmq.ide

import com.intellij.openapi.editor.DefaultLanguageHighlighterColors
import com.intellij.openapi.editor.Editor
import com.intellij.openapi.editor.EditorCustomElementRenderer
import com.intellij.openapi.editor.Inlay
import com.intellij.openapi.editor.colors.CodeInsightColors
import com.intellij.openapi.editor.ex.util.EditorUtil
import com.intellij.openapi.editor.markup.TextAttributes
import java.awt.Color
import java.awt.Font
import java.awt.Graphics
import java.awt.Graphics2D
import java.awt.Rectangle
import java.awt.RenderingHints

class BrokerHintRenderer(val label: HintLabel, val target: BrokerTarget) : EditorCustomElementRenderer {
    private fun font(editor: Editor): Font {
        val scheme = editor.colorsScheme
        val style = scheme.getAttributes(DefaultLanguageHighlighterColors.INLAY_DEFAULT).fontType
        return EditorUtil.getEditorFont().deriveFont(style, (scheme.editorFontSize2D - 1f).coerceAtLeast(1f))
    }

    override fun calcWidthInPixels(inlay: Inlay<*>): Int =
        inlay.editor.contentComponent.getFontMetrics(font(inlay.editor)).stringWidth(label.text) + 2 * PADDING

    override fun paint(inlay: Inlay<*>, g: Graphics, targetRegion: Rectangle, textAttributes: TextAttributes) {
        val editor = inlay.editor
        val scheme = editor.colorsScheme
        val attributes = scheme.getAttributes(DefaultLanguageHighlighterColors.INLAY_DEFAULT)
        val foreground = attributes.foregroundColor ?: scheme.defaultForeground
        val graphics = g.create() as Graphics2D
        try {
            graphics.font = font(editor)
            val metrics = editor.contentComponent.getFontMetrics(graphics.font)
            val height = minOf(metrics.height, targetRegion.height)
            val top = targetRegion.y + (targetRegion.height - height) / 2
            val baseline = top + metrics.ascent
            val x = targetRegion.x + PADDING

            graphics.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
            attributes.backgroundColor?.let {
                graphics.color = it
                graphics.fillRoundRect(targetRegion.x, top, targetRegion.width, height, 6, 6)
            }

            graphics.color = foreground
            if (label.tone == HintTone.WARNING && label.text.startsWith("●")) {
                graphics.color = scheme.getAttributes(CodeInsightColors.WARNINGS_ATTRIBUTES)?.effectColor ?: Color.ORANGE
                graphics.drawString("●", x, baseline)
                graphics.color = foreground
                graphics.drawString(label.text.substring(1), x + metrics.charWidth('●'), baseline)
            } else {
                graphics.drawString(label.text, x, baseline)
            }
        } finally {
            graphics.dispose()
        }
    }

    private companion object {
        const val PADDING = 4
    }
}
