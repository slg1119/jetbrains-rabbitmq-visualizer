package io.github.slg1119.rabbitmq.ide

import com.intellij.ide.actions.searcheverywhere.FoundItemDescriptor
import com.intellij.ide.actions.searcheverywhere.SearchEverywhereContributor
import com.intellij.openapi.components.service
import com.intellij.openapi.progress.EmptyProgressIndicator
import com.intellij.testFramework.fixtures.BasePlatformTestCase
import com.intellij.ui.SimpleColoredComponent
import com.intellij.ui.SimpleTextAttributes
import com.intellij.util.Processor
import kotlinx.serialization.json.JsonObject
import java.text.NumberFormat
import javax.swing.JList

class BrokerSearchPlatformTest : BasePlatformTestCase() {
    private fun fixtureCatalog(): HintCatalog {
        val queues = listOf("orders", "orders.created", "old-orders", "o-r-d-e-r-s").map {
            QueueInfo("/orders", it, 1200, 4, 1, 0.0, 0.0, false)
        }
        val exchanges = listOf(ExchangeInfo("/", "orders", "topic"))
        return HintCatalog(queues.groupBy { it.name }, exchanges.groupBy { it.name }, "/orders")
    }

    private fun fetch(contributor: BrokerSearchContributor, pattern: String): List<FoundItemDescriptor<BrokerSearchItem>> {
        val items = mutableListOf<FoundItemDescriptor<BrokerSearchItem>>()
        contributor.fetchWeightedElements(pattern, EmptyProgressIndicator(), Processor { items.add(it); true })
        return items
    }

    fun testWeightedSearchAndEmptyPattern() {
        val contributor = BrokerSearchContributor(project) { fixtureCatalog() }
        val items = fetch(contributor, "orders")
        assertEquals(listOf("orders", "orders", "orders.created", "old-orders", "o-r-d-e-r-s"), items.map { it.item.target.name })
        assertEquals(listOf(BrokerKind.QUEUE, BrokerKind.EXCHANGE), items.take(2).map { it.item.target.kind })
        assertTrue(items.zipWithNext().all { (a, b) -> a.weight > b.weight })
        assertTrue(fetch(contributor, "").isEmpty())
    }

    fun testNoSuccessfulSnapshot() {
        assertTrue(fetch(BrokerSearchContributor(project), "orders").isEmpty())
    }

    fun testSelectionReachesNavigationReceiver() {
        val navigation = project.service<BrokerNavigation>()
        val payloads = mutableListOf<JsonObject>()
        val receiver: (JsonObject) -> Unit = { payloads.add(it) }
        navigation.ready(receiver)
        try {
            val contributor = BrokerSearchContributor(project) { fixtureCatalog() }
            val selected = fetch(contributor, "orders").first().item
            assertTrue(contributor.processSelectedItem(selected, 0, "orders"))
            assertEquals(listOf(navigationPayload(BrokerTarget(BrokerKind.QUEUE, "/orders", "orders"))), payloads)
        } finally {
            navigation.close(receiver)
        }
    }

    fun testRenderedFragments() {
        val contributor = BrokerSearchContributor(project) { fixtureCatalog() }
        val items = fetch(contributor, "orders").take(2).map { it.item }
        val expected = listOf("queue · /orders · ${NumberFormat.getIntegerInstance().format(1204)} messages", "exchange · / · topic")
        for ((item, detail) in items.zip(expected)) {
            val rendered = contributor.getElementsRenderer().getListCellRendererComponent(JList(arrayOf(item)), item, 0, false, false) as SimpleColoredComponent
            val iterator = rendered.iterator()
            assertEquals(item.target.name, iterator.next())
            assertEquals("   $detail", iterator.next())
            assertEquals(SimpleTextAttributes.GRAYED_ATTRIBUTES, iterator.textAttributes)
        }
    }

    fun testRegisteredFactory() {
        assertTrue(SearchEverywhereContributor.EP_NAME.extensionList.any { it is BrokerSearchContributorFactory })
    }
}
