package io.github.slg1119.rabbitmq.ide

import com.intellij.ide.actions.searcheverywhere.WeightedSearchEverywhereContributor
import com.intellij.ide.actions.searcheverywhere.FoundItemDescriptor
import com.intellij.ide.actions.searcheverywhere.SearchEverywhereContributorFactory
import com.intellij.openapi.actionSystem.AnActionEvent
import com.intellij.openapi.components.service
import com.intellij.openapi.progress.ProgressIndicator
import com.intellij.openapi.project.Project
import com.intellij.openapi.util.IconLoader
import com.intellij.ui.ColoredListCellRenderer
import com.intellij.ui.SimpleTextAttributes
import com.intellij.util.Processor
import java.text.NumberFormat
import javax.swing.JList

class BrokerSearchContributorFactory : SearchEverywhereContributorFactory<BrokerSearchItem> {
    override fun isAvailable(project: Project?) = project != null
    override fun createContributor(initEvent: AnActionEvent) = BrokerSearchContributor(initEvent.project)
}

class BrokerSearchContributor(
    private val project: Project?,
    private val catalog: (Project) -> HintCatalog = { BrokerHints.get(it).searchCatalog() },
) : WeightedSearchEverywhereContributor<BrokerSearchItem> {
    override fun getSearchProviderId() = javaClass.simpleName
    override fun getGroupName() = "Queue Visualizer"
    override fun isShownInSeparateTab() = true
    override fun getSortWeight() = 500
    override fun showInFindResults() = false
    override fun isDumbAware() = true
    override fun fetchWeightedElements(pattern: String, progressIndicator: ProgressIndicator, consumer: Processor<in FoundItemDescriptor<BrokerSearchItem>>) {
        val current = project ?: return
        // The public contributor API does not identify whether All or Queue Visualizer is selected.
        if (current.isDisposed || pattern.isEmpty()) return
        for (item in searchBroker(catalog(current), pattern, progressIndicator::checkCanceled)) {
            progressIndicator.checkCanceled()
            if (!consumer.process(FoundItemDescriptor(item, item.priority))) return
        }
    }
    override fun processSelectedItem(selected: BrokerSearchItem, modifiers: Int, searchText: String): Boolean {
        project?.takeUnless { it.isDisposed }?.service<BrokerNavigation>()?.open(selected.target)
        return true
    }
    override fun getElementsRenderer() = object : ColoredListCellRenderer<BrokerSearchItem>() {
        override fun customizeCellRenderer(list: JList<out BrokerSearchItem>, value: BrokerSearchItem, index: Int, selected: Boolean, hasFocus: Boolean) {
            icon = IconLoader.getIcon("/icons/rabbit.svg", BrokerSearchContributor::class.java)
            append(value.target.name)
            val detail = value.messages?.let { NumberFormat.getIntegerInstance().format(it) + " messages" } ?: value.type.orEmpty()
            append("   " + listOf(value.target.kind.name.lowercase(), value.target.vhost, detail).filter { it.isNotEmpty() }.joinToString(" · "), SimpleTextAttributes.GRAYED_ATTRIBUTES)
        }
    }
}
