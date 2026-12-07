package io.github.slg1119.rabbitmq.ide

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ComposeDetectTest {
    @Test fun shortPortsAndMapEnvironment() {
        val service = ComposeDetect.parse("""
            services:
              shop-rabbit:
                image: rabbitmq:4.2-management
                ports:
                  - "127.0.0.1:35672:15672"
                  - "25672:5672"
                environment:
                  RABBITMQ_DEFAULT_USER: shop
                  RABBITMQ_DEFAULT_PASS: "fictional-secret # part of value"
                  RABBITMQ_DEFAULT_VHOST: /shop # comment
              web:
                image: nginx
            volumes:
              data:
        """.trimIndent()).single()
        assertEquals("shop-rabbit", service.name)
        assertEquals(2, service.line)
        assertEquals(35672, service.managementPort)
        assertEquals(25672, service.amqpPort)
        assertEquals("shop", service.username)
        assertEquals("fictional-secret # part of value", service.password)
        assertEquals("/shop", service.vhost)
        assertTrue(service.managementEnabled)
        assertFalse(service.toString().contains("fictional-secret"))
    }

    @Test fun longPortAndListEnvironment() {
        val service = ComposeDetect.parse("""
            services:
              orders:
                image: 'rabbitmq:4.2-management'
                ports:
                  - target: 15672
                    published: "35672"
                    protocol: tcp
                  - published: 25672
                    target: 5672
                environment:
                  - RABBITMQ_DEFAULT_USER=shop
                  - "RABBITMQ_DEFAULT_PASS=fictional"
                  - RABBITMQ_DEFAULT_VHOST=/shop
        """.trimIndent()).single()
        assertEquals(35672, service.managementPort)
        assertEquals(25672, service.amqpPort)
        assertEquals("shop", service.username)
        assertEquals("fictional", service.password)
        assertEquals("/shop", service.vhost)
    }

    @Test fun defaultsAndUnresolvedVariables() {
        val service = ComposeDetect.parse("""
            services:
              orders:
                image: rabbitmq:${'$'}{RABBIT_TAG:-4.2-management}
                ports:
                  - "${'$'}{WEB_PORT:-15672}:15672"
                  - "${'$'}{AMQP_PORT}:5672"
                environment:
                  RABBITMQ_DEFAULT_USER: ${'$'}{SHOP_USER:-guest}
                  RABBITMQ_DEFAULT_PASS: ${'$'}{SHOP_PASSWORD}
                  RABBITMQ_DEFAULT_VHOST: ${'$'}{SHOP_VHOST:-/shop}
        """.trimIndent()).single()
        assertTrue(service.managementEnabled)
        assertEquals(15672, service.managementPort)
        assertNull(service.amqpPort)
        assertEquals("guest", service.username)
        assertNull(service.password)
        assertEquals("/shop", service.vhost)
    }

    @Test fun multipleServicesAndIndentlessLists() {
        val services = ComposeDetect.parse("""
            services:
              orders:
                image: rabbitmq:4.2
                ports:
                - 5672:5672
              retries:
                image: rabbitmq:4.2-management
                ports:
                - 15672:15672
                - "5672:5672/udp"
              shop:
                image: nginx
        """.trimIndent())
        assertEquals(listOf("orders", "retries"), services.map { it.name })
        assertFalse(services[0].managementEnabled)
        assertNull(services[0].managementPort)
        assertEquals(5672, services[0].amqpPort)
        assertTrue(services[1].managementEnabled)
        assertEquals(15672, services[1].managementPort)
        assertNull(services[1].amqpPort)
    }

    @Test fun unrelatedMappingsAreIgnored() {
        assertTrue(ComposeDetect.parse("volumes:\n  rabbitmq:\n    image: rabbitmq").isEmpty())
        assertTrue(ComposeDetect.parse("services:\n  web:\n    image: nginx").isEmpty())
    }
}
