package io.github.slg1119.rabbitmq.ide

import com.intellij.ide.ui.LafManagerListener
import com.intellij.openapi.Disposable
import com.intellij.openapi.application.ApplicationManager
import kotlinx.serialization.json.*
import com.intellij.ui.JBColor
import java.awt.Color
import javax.swing.UIManager

/** Resolve colors against the active IDE look and feel each time. */
internal fun themeCss(): JsonObject = buildJsonObject {
    fun css(name: String, key: String, fallback: Color) {
        val color = UIManager.getColor(key) ?: fallback
        put("--orca-$name", "#%06x".format(color.rgb and 0xffffff))
    }
    css("background", "Panel.background", JBColor.background())
    css("foreground", "Label.foreground", JBColor.foreground())
    css("card", "TextField.background", JBColor.background())
    css("border", "Component.borderColor", JBColor.GRAY)
    css("muted", "Button.background", JBColor.background())
    css("muted-foreground", "Label.disabledForeground", JBColor.GRAY)
    css("primary", "Component.focusColor", JBColor.BLUE)
    css("primary-foreground", "List.selectionForeground", JBColor.WHITE)
    css("accent", "List.selectionBackground", JBColor.GRAY)
    css("ring", "Component.focusColor", JBColor.BLUE)
    css("destructive", "Component.errorFocusColor", JBColor.RED)
    css("warning", "Component.warningFocusColor", JBColor.ORANGE)
    css("success", "Actions.Green", JBColor.GREEN)
}

internal fun themeScript(): String =
    "Object.entries(${themeCss()}).forEach(([key,value])=>document.documentElement.style.setProperty(key,value));"


class ThemeSync(host:IdeHost,parent:Disposable){
    init{
        ApplicationManager.getApplication().messageBus.connect(parent).subscribe(LafManagerListener.TOPIC,LafManagerListener{
            host.broadcast("theme",buildJsonObject{put("colorScheme",scheme());put("css",themeCss())})
        })
    }
}
