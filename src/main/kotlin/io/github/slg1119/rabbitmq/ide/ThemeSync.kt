package io.github.slg1119.rabbitmq.ide

import com.intellij.ide.ui.LafManagerListener
import com.intellij.openapi.Disposable
import com.intellij.openapi.application.ApplicationManager
import kotlinx.serialization.json.*

class ThemeSync(host:IdeHost,parent:Disposable){
    init{
        ApplicationManager.getApplication().messageBus.connect(parent).subscribe(LafManagerListener.TOPIC,LafManagerListener{
            host.broadcast("theme",buildJsonObject{put("colorScheme",scheme())})
        })
    }
}
