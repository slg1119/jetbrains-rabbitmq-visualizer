package io.github.slg1119.rabbitmq.ide

import com.intellij.codeInsight.daemon.DaemonCodeAnalyzer
import com.intellij.openapi.Disposable
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.application.ModalityState
import com.intellij.openapi.application.ReadAction
import com.intellij.openapi.components.Service
import com.intellij.openapi.components.service
import com.intellij.openapi.editor.Editor
import com.intellij.openapi.editor.EditorFactory
import com.intellij.openapi.editor.Inlay
import com.intellij.openapi.editor.event.DocumentEvent
import com.intellij.openapi.editor.event.DocumentListener
import com.intellij.openapi.editor.event.EditorFactoryEvent
import com.intellij.openapi.editor.event.EditorFactoryListener
import com.intellij.openapi.editor.event.EditorMouseListener
import com.intellij.openapi.editor.event.EditorMouseEvent
import com.intellij.openapi.editor.event.EditorMouseMotionListener
import com.intellij.openapi.fileEditor.FileDocumentManager
import com.intellij.openapi.project.Project
import com.intellij.openapi.roots.ProjectFileIndex
import com.intellij.openapi.startup.ProjectActivity
import com.intellij.psi.PsiDocumentManager
import com.intellij.util.Alarm
import com.intellij.util.concurrency.AppExecutorUtil
import io.github.slg1119.rabbitmq.service.BrokerNames
import kotlinx.serialization.json.*
import java.util.concurrent.ConcurrentHashMap
import javax.swing.SwingUtilities

/** Settings key for the editor hints toggle (see defaultSettings()). */
const val EDITOR_HINTS_KEY = "editorHints"
internal const val MAX_FILE_CHARS = 1_000_000

/** Broker names and numbers the hints read; replaced as a whole on each snapshot. */
data class HintCatalog(val queues: Map<String, List<QueueInfo>>, val exchanges: Map<String, List<ExchangeInfo>>, val vhost: String?) {
    val names: Set<String> get() = queues.keys + exchanges.keys
    fun label(name: String): HintLabel? =
        queues[name]?.let { queueLabel(it, vhost) } ?: exchanges[name]?.let { exchangeLabel(it, vhost) }
    fun target(name: String): BrokerTarget? =
        queues[name]?.let { list ->
            (list.firstOrNull { it.vhost == vhost } ?: list.firstOrNull())?.let {
                BrokerTarget(BrokerKind.QUEUE, it.vhost, it.name)
            }
        } ?: exchanges[name]?.let { list ->
            (list.firstOrNull { it.vhost == vhost } ?: list.firstOrNull())?.let {
                BrokerTarget(BrokerKind.EXCHANGE, it.vhost, it.name)
            }
        }
    companion object { val EMPTY = HintCatalog(emptyMap(), emptyMap(), null) }
}

/**
 * Draws a small live label after string literals that name a queue or exchange, in this project's editors.
 * Matching is pure (CodeHints.kt); this class only keeps the inlays in step with the documents and snapshots.
 */
@Service(Service.Level.PROJECT)
class BrokerHints(private val project: Project) : Disposable {
    @Volatile private var catalog = HintCatalog.EMPTY
    @Volatile private var inspectedNames: BrokerNames? = null
    private val inlays = ConcurrentHashMap<Editor, List<Inlay<BrokerHintRenderer>>>()
    private val alarm = Alarm(Alarm.ThreadToUse.POOLED_THREAD, this)
    private val pending = ConcurrentHashMap.newKeySet<Editor>()
    private val app = RabbitApp.get()
    private val eventListener: (String, JsonElement) -> Unit = { channel, payload ->
        val event = (payload as? JsonObject)?.get("event")?.jsonPrimitive?.contentOrNull
        if (channel == "plugin" && event == "rmq.updated") onSnapshot()
        if (channel == "settings" && (payload as? JsonObject)?.get("key")?.jsonPrimitive?.contentOrNull == EDITOR_HINTS_KEY) refreshAll()
    }

    init {
        app.host.events.add(eventListener)
        val factory = EditorFactory.getInstance()
        factory.addEditorFactoryListener(object : EditorFactoryListener {
            override fun editorCreated(event: EditorFactoryEvent) { if (event.editor.project == project) schedule(event.editor) }
            override fun editorReleased(event: EditorFactoryEvent) { inlays.remove(event.editor); pending.remove(event.editor) }
        }, this)
        factory.eventMulticaster.addDocumentListener(object : DocumentListener {
            override fun documentChanged(event: DocumentEvent) {
                factory.getEditors(event.document, project).forEach { schedule(it) }
            }
        }, this)
        factory.eventMulticaster.addEditorMouseMotionListener(object : EditorMouseMotionListener {
            override fun mouseMoved(event: EditorMouseEvent) {
                if (event.editor.project != project) return
                val renderer = event.inlay?.renderer as? BrokerHintRenderer
                event.editor.contentComponent.toolTipText =
                    renderer?.let { "<html>" + it.label.tooltip.replace("&", "&amp;").replace("<", "&lt;").replace("\n", "<br>") + "</html>" }
            }
        }, this)
        factory.eventMulticaster.addEditorMouseListener(object : EditorMouseListener {
            override fun mouseClicked(event: EditorMouseEvent) {
                if (event.editor.project != project || !SwingUtilities.isLeftMouseButton(event.mouseEvent)) return
                val renderer = event.inlay?.renderer as? BrokerHintRenderer ?: return
                project.service<BrokerNavigation>().open(renderer.target)
                event.consume()
            }
        }, this)
        onSnapshot()
    }

    fun searchCatalog(): HintCatalog = catalog

    fun targetAtCaret(editor: Editor): BrokerTarget? {
        val document = editor.document
        val offset = editor.caretModel.offset
        val line = document.getLineNumber(offset)
        val start = document.getLineStartOffset(line)
        val end = document.getLineEndOffset(line)
        val current = catalog
        val match = findMatches(document.charsSequence.subSequence(start, end).toString(), current.names)
            .firstOrNull { offset - start > it.start && offset - start < it.end } ?: return null
        return current.target(match.name)
    }

    private fun enabled(): Boolean = app.host.settings.get(EDITOR_HINTS_KEY)?.jsonPrimitive?.booleanOrNull != false

    private fun onSnapshot() {
        val service = app.service
        val snapshot = service.snapshot
        val names = service.brokerNames
        if (names != inspectedNames) {
            inspectedNames = names
            // A new poll changes diagnostics without changing the PSI. Ignore depth-only updates.
            ApplicationManager.getApplication().invokeLater {
                if (project.isDisposed) return@invokeLater
                val documents = PsiDocumentManager.getInstance(project)
                val daemon = DaemonCodeAnalyzer.getInstance(project)
                EditorFactory.getInstance().allEditors.asSequence().filter { it.project == project }
                    .map { it.document }.distinct().mapNotNull { documents.getPsiFile(it) }.forEach { daemon.restart(it) }
            }
        }
        if (snapshot.status != "ok") { catalog = HintCatalog.EMPTY; refreshAll(); return }
        val queues = snapshot.queues.map {
            QueueInfo(it.vhost, it.name, it.ready, it.unacked, it.consumers.toInt(), it.publishRate, it.deliverRate, it.isDlq)
        }.groupBy { it.name }
        val exchanges = names?.exchanges.orEmpty().map { ExchangeInfo(it.vhost, it.name, it.type) }
        catalog = HintCatalog(queues, exchanges.groupBy { it.name }, snapshot.profile?.vhost?.ifEmpty { null })
        refreshAll()
    }

    fun refreshAll() {
        EditorFactory.getInstance().allEditors.filter { it.project == project }.forEach { schedule(it) }
    }

    private fun schedule(editor: Editor) {
        if (project.isDisposed) return
        if (pending.add(editor)) alarm.addRequest({ pending.remove(editor); refresh(editor) }, 300)
    }

    private fun refresh(editor: Editor) {
        if (editor.isDisposed || project.isDisposed) return
        val current = catalog
        if (!enabled() || current.names.isEmpty()) { apply(editor, emptyList(), current); return }
        ReadAction.nonBlocking<List<Match>> {
            val document = editor.document
            if (document.textLength > MAX_FILE_CHARS) return@nonBlocking emptyList()
            val file = FileDocumentManager.getInstance().getFile(document)
            if (file != null && !ProjectFileIndex.getInstance(project).isInContent(file)) return@nonBlocking emptyList()
            findMatches(document.charsSequence.toString(), current.names)
        }.expireWith(this).coalesceBy(this, editor)
            .finishOnUiThread(ModalityState.any()) { matches -> apply(editor, matches, current) }
            .submit(AppExecutorUtil.getAppExecutorService())
    }

    private fun apply(editor: Editor, matches: List<Match>, current: HintCatalog) {
        val run = Runnable {
            if (editor.isDisposed) return@Runnable
            inlays.remove(editor)?.forEach { if (it.isValid) it.dispose() }
            if (matches.isEmpty()) return@Runnable
            val added = matches.mapNotNull { m ->
                val label = current.label(m.name) ?: return@mapNotNull null
                if (m.end > editor.document.textLength) return@mapNotNull null
                val target = current.target(m.name) ?: return@mapNotNull null
                editor.inlayModel.addInlineElement(m.end, true, BrokerHintRenderer(label, target))
            }
            if (added.isNotEmpty()) inlays[editor] = added
        }
        if (ApplicationManager.getApplication().isDispatchThread) run.run() else ApplicationManager.getApplication().invokeLater(run, ModalityState.any())
    }

    override fun dispose() {
        app.host.events.remove(eventListener)
        val all = inlays.values.flatten()
        inlays.clear()
        ApplicationManager.getApplication().invokeLater { all.forEach { if (it.isValid) it.dispose() } }
    }

    companion object { fun get(project: Project): BrokerHints = project.service() }
}

/** Starts the hints for each opened project. */
class BrokerHintsStartup : ProjectActivity {
    override suspend fun execute(project: Project) { BrokerHints.get(project) }
}
