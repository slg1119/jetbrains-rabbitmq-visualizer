package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.ide.actions.CreateFileFromTemplateAction
import com.intellij.ide.actions.CreateFileFromTemplateDialog
import com.intellij.openapi.project.Project
import com.intellij.psi.PsiDirectory

class RmqNewFileAction : CreateFileFromTemplateAction(
    "RabbitMQ Publish File", "Create a RabbitMQ publish request file", RmqFileType.INSTANCE.icon,
) {
    override fun buildDialog(project: Project, directory: PsiDirectory, builder: CreateFileFromTemplateDialog.Builder) {
        builder.setTitle("New RabbitMQ Publish File")
            .addKind("RabbitMQ Publish File", RmqFileType.INSTANCE.icon, "RabbitMQ Publish File")
    }

    override fun getActionName(directory: PsiDirectory, newName: String, templateName: String) =
        "Create RabbitMQ Publish File"
}
