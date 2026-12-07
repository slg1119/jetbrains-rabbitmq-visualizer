package io.github.slg1119.rabbitmq.core

import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ConfigTest {
    private fun parse(raw: String) = parseSettings(RmqJson.parseToJsonElement(raw).jsonObject)
    @Test fun `wrong types ignored`() {
        assertEquals(DEFAULT_CONFIG, parse("""{"url":42,"warnAt":"1","warnOnDlq":0}"""))
    }
    @Test fun `bad metric ignored`() {
        assertEquals("messages", parse("""{"metric":"bogus"}""").metric)
    }
    @Test fun `negative ints ignored except pollSeconds`() {
        assertEquals(DEFAULT_CONFIG.warnAt, parse("""{"warnAt":-1}""").warnAt)
        assertEquals(2, parse("""{"pollSeconds":-1}""").pollSeconds)
    }
    @Test fun `pollSeconds clamped 2 to 300`() {
        assertEquals(2, parse("""{"pollSeconds":0}""").pollSeconds)
        assertEquals(300, parse("""{"pollSeconds":999}""").pollSeconds)
    }
    @Test fun `non integers ignored`() {
        assertEquals(DEFAULT_CONFIG, parse("""{"pollSeconds":2.5,"dangerAt":1.5}"""))
    }
}
