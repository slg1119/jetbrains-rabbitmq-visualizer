package io.github.slg1119.rabbitmq.ide

import com.intellij.lang.annotation.HighlightSeverity
import com.intellij.testFramework.fixtures.BasePlatformTestCase
import io.github.slg1119.rabbitmq.domain.SnapshotProfile
import io.github.slg1119.rabbitmq.service.BrokerNames

class MissingBrokerResourcePlatformTest : BasePlatformTestCase() {
    private val profile = SnapshotProfile("dev", "Development", "saved", "http://example.test", "test", "/", false, false)
    private val names = BrokerNames(profile, "", setOf("known"), emptySet())

    fun testMissingQueueAndExchange() {
        myFixture.enableInspections(MissingBrokerResourceInspection { names })
        myFixture.configureByText("sample.txt", """ch.consume("orders.<caret>created"); ch.checkExchange("payments"); ch.consume("known")""")
        val highlights = myFixture.doHighlighting().filter { it.description?.contains("does not exist on") == true }
        assertEquals(listOf("Queue \"orders.created\" does not exist on Development (vhost /)",
            "Exchange \"payments\" does not exist on Development (vhost /)"), highlights.map { it.description })
        assertEquals(listOf("\"orders.created\"", "\"payments\""),
            highlights.map { myFixture.file.text.substring(it.startOffset, it.endOffset) })
        assertTrue(highlights.all { it.severity == HighlightSeverity.WEAK_WARNING })
        assertNotNull(myFixture.findSingleIntention("Create queue \"orders.created\" on Development"))
        myFixture.editor.caretModel.moveToOffset(highlights.last().startOffset + 1)
        assertNotNull(myFixture.findSingleIntention("Create exchange \"payments\" on Development"))
    }

    fun testReadOnlyWarnsWithoutCreation() {
        myFixture.enableInspections(MissingBrokerResourceInspection { names.copy(profile = profile.copy(readOnly = true)) })
        myFixture.configureByText("sample.txt", """ch.publish("orders<caret>", "key", body)""")
        assertTrue(myFixture.doHighlighting().any { it.description == "Exchange \"orders\" does not exist on Development (vhost /)" })
        assertTrue(myFixture.filterAvailableIntentions("Create exchange").isEmpty())
    }

    fun testWithoutConnectedRabbitProfile() {
        myFixture.enableInspections(MissingBrokerResourceInspection { null })
        myFixture.configureByText("sample.txt", """ch.consume("orders<caret>")""")
        assertFalse(myFixture.doHighlighting().any { it.description?.contains("does not exist on") == true })
        assertTrue(myFixture.filterAvailableIntentions("Create queue").isEmpty())
    }
}
