package io.github.slg1119.rabbitmq.ide

import com.intellij.codeInsight.intention.preview.IntentionPreviewInfo
import com.intellij.codeInspection.LocalInspectionTool
import com.intellij.codeInspection.LocalQuickFix
import com.intellij.codeInspection.ProblemDescriptor
import com.intellij.codeInspection.ProblemsHolder
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.ComboBox
import com.intellij.openapi.ui.DialogWrapper
import com.intellij.openapi.ui.ValidationInfo
import com.intellij.openapi.util.TextRange
import com.intellij.openapi.util.text.StringUtil
import com.intellij.psi.PsiElementVisitor
import com.intellij.psi.PsiFile
import com.intellij.ui.components.JBCheckBox
import com.intellij.ui.components.JBTextField
import com.intellij.util.ui.FormBuilder
import io.github.slg1119.rabbitmq.broker.RABBITMQ
import io.github.slg1119.rabbitmq.core.RpcError
import io.github.slg1119.rabbitmq.core.failure
import io.github.slg1119.rabbitmq.domain.SnapshotProfile
import io.github.slg1119.rabbitmq.domain.snapshotProfile
import io.github.slg1119.rabbitmq.handlers.declareExchange
import io.github.slg1119.rabbitmq.handlers.declareQueue
import io.github.slg1119.rabbitmq.service.BrokerNames
import io.github.slg1119.rabbitmq.service.RabbitService
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.launch
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import javax.swing.JComponent

internal class MissingBrokerResourceInspection(
    private val cached: () -> BrokerNames? = {
        ApplicationManager.getApplication().getServiceIfCreated(RabbitApp::class.java)?.service?.brokerNames
    },
) : LocalInspectionTool() {
    override fun buildVisitor(holder: ProblemsHolder, isOnTheFly: Boolean): PsiElementVisitor {
        val names = cached() ?: return PsiElementVisitor.EMPTY_VISITOR
        return object : PsiElementVisitor() {
            override fun visitFile(file: PsiFile) {
                if (file.textLength > MAX_FILE_CHARS || file.viewProvider.baseLanguage != file.language) return
                for ((kind, match) in brokerReferences(file.text)) {
                    val missing = when (kind) {
                        BrokerKind.QUEUE -> names.missingQueue(match.name)
                        BrokerKind.EXCHANGE -> names.missingExchange(match.name)
                    }
                    if (!missing) continue
                    val label = kind.key.replaceFirstChar { it.uppercase() }
                    val message = "$label \"${match.name}\" does not exist on ${names.profile.name} (vhost ${names.vhost})"
                    val range = TextRange(match.start, match.end)
                    if (names.profile.readOnly) holder.registerProblem(file, range, message)
                    else holder.registerProblem(file, range, message, CreateBrokerResource(kind, match.name, names.profile))
                }
            }
        }
    }
}

private class CreateBrokerResource(
    private val kind: BrokerKind,
    private val name: String,
    private val profile: SnapshotProfile,
) : LocalQuickFix {
    override fun getFamilyName() = "Create ${kind.key} \"$name\" on ${profile.name}"
    override fun startInWriteAction() = false
    override fun generatePreview(project: Project, previewDescriptor: ProblemDescriptor) = IntentionPreviewInfo.EMPTY

    override fun applyFix(project: Project, descriptor: ProblemDescriptor) {
        val app = RabbitApp.get()
        val dialog = DeclareDialog(project, familyName, kind, profile.vhost.ifEmpty { "/" })
        if (!dialog.showAndGet()) return
        val target = BrokerTarget(kind, dialog.vhost.text, name)
        val type = dialog.type.selectedItem as String
        val durable = dialog.durable.isSelected
        app.scope.launch {
            val error = try {
                declareMissing(app.service, profile, target, type, durable)
                null
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Do not display server response bodies or credentials in the editor.
                when ((e as? RpcError)?.code) {
                    "not_permitted" -> "The profile changed or does not permit creation."
                    "invalid_params" -> "RabbitMQ rejected the declaration. Check the vhost and options."
                    else -> "Could not create the ${kind.key}. Check the broker connection."
                }
            }
            if (project.isDisposed) return@launch
            NotificationGroupManager.getInstance().getNotificationGroup("RabbitMQ Visualizer")
                .createNotification(StringUtil.escapeXmlEntities(familyName),
                    error ?: "Created in vhost ${StringUtil.escapeXmlEntities(target.vhost)}.",
                    if (error == null) NotificationType.INFORMATION else NotificationType.ERROR)
                .notify(project)
        }
    }
}

/** Pin the operation to the connection confirmed by the user, even when a switch races the dialog.
 * Both panel handlers use mutate(), which enforces read-only mode and schedules the refresh. */
internal suspend fun declareMissing(
    service: RabbitService, expected: SnapshotProfile, target: BrokerTarget, type: String, durable: Boolean,
) {
    val pc = service.loadProfileConnection()
    val active = pc.active
    val current = snapshotProfile(active.resolved, pc.config, pc.readOnly, active.pinned, active.detected?.profile)
    if (pc.readOnly || current != expected || service.brokerNames?.profile != expected || pc.provider.kind != RABBITMQ) {
        throw failure("not_permitted", "The profile changed or does not permit creation.")
    }
    val input = buildJsonObject {
        put("name", target.name)
        put("vhost", target.vhost)
        put("durable", durable)
        if (target.kind == BrokerKind.QUEUE) putJsonObject("arguments") { put("x-queue-type", type) }
        else put("type", type)
    }
    when (target.kind) {
        BrokerKind.QUEUE -> declareQueue(service, input, pc.connection)
        BrokerKind.EXCHANGE -> declareExchange(service, input, pc.connection)
    }
}

private class DeclareDialog(project: Project, heading: String, kind: BrokerKind, host: String) : DialogWrapper(project) {
    val vhost = JBTextField(host, 24)
    val durable = JBCheckBox("Durable", true)
    val type = ComboBox(if (kind == BrokerKind.QUEUE) arrayOf("classic", "quorum")
        else arrayOf("direct", "topic", "fanout", "headers"))

    init {
        title = heading
        setOKButtonText("Create")
        type.addActionListener {
            durable.isEnabled = type.selectedItem != "quorum"
            if (!durable.isEnabled) durable.isSelected = true
        }
        init()
    }

    override fun createCenterPanel(): JComponent = FormBuilder.createFormBuilder()
        .addLabeledComponent("Vhost", vhost)
        .addLabeledComponent("Type", type)
        .addComponent(durable).panel

    override fun doValidate() = if (vhost.text.isBlank()) ValidationInfo("Enter a vhost.", vhost) else null
}
