package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.openapi.components.PersistentStateComponent
import com.intellij.openapi.components.State
import com.intellij.openapi.components.Storage
import com.intellij.openapi.components.StoragePathMacros

@State(name = "RabbitMQPublishEnvironment", storages = [Storage(StoragePathMacros.WORKSPACE_FILE)])
class RmqEnvironmentState : PersistentStateComponent<RmqEnvironmentState.Selection> {
    class Selection { var environment: String? = null }
    private var selection = Selection()
    var environment: String?
        get() = selection.environment
        set(value) { selection.environment = value }
    override fun getState() = selection
    override fun loadState(state: Selection) { selection = state }
}
