package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.lang.Language
import com.intellij.openapi.fileTypes.LanguageFileType
import com.intellij.openapi.util.IconLoader

object RmqLanguage : Language("RabbitMQ Publish")

class RmqFileType private constructor() : LanguageFileType(RmqLanguage) {
    override fun getName() = "RabbitMQ Publish"
    override fun getDescription() = "RabbitMQ publish request file"
    override fun getDefaultExtension() = "rmq"
    override fun getIcon() = IconLoader.getIcon("/icons/rabbit.svg", RmqFileType::class.java)

    companion object {
        @JvmField val INSTANCE = RmqFileType()
    }
}
