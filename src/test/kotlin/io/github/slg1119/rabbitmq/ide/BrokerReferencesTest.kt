package io.github.slg1119.rabbitmq.ide

import io.github.slg1119.rabbitmq.ide.BrokerKind.EXCHANGE
import io.github.slg1119.rabbitmq.ide.BrokerKind.QUEUE
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class BrokerReferencesTest {
    private fun check(source: String, vararg expected: Pair<BrokerKind, String>) {
        val refs = brokerReferences(source)
        assertEquals(expected.toList(), refs.map { it.kind to it.match.name }, source)
        for ((_, m) in refs) {
            val literal = source.substring(m.start, m.end)
            assertEquals(literal.first(), literal.last())
            assertEquals(m.name, literal.drop(1).dropLast(1))
        }
    }

    @Test fun spring() {
        check("""@RabbitListener(queues = "x")""", QUEUE to "x")
        check("""@RabbitListener(id = "listener", queues = ["x", "y"], ackMode = "auto")""", QUEUE to "x", QUEUE to "y")
        check("""@RabbitListener(queues = {"x", "y", OTHER})""", QUEUE to "x", QUEUE to "y")
        check("""template.convertAndSend("orders", "key", data, options)""", EXCHANGE to "orders")
        check("""convertAndSend("orders", key(a, b), "body")""", EXCHANGE to "orders")
        check("""convertAndSend("queue", makeMessage("hello", "there"))""")
        check("""convertAndSend("key,extra", "body", )""")
        check("""fun foo() { val queues = "x"; queues = ["y"] }""")
    }

    @Test fun pika() {
        check("channel.basic_consume(queue='x', on_message_callback=cb)", QUEUE to "x")
        check("channel.basic_publish(routing_key='ignore', exchange='x', body='hi')", EXCHANGE to "x")
        check("channel.basic_publish(exchange='',\n routing_key='x', body=message)", QUEUE to "x")
        check("basic_publish(exchange=variable, routing_key='x')")
        check("basic_consume(queue='x'", QUEUE to "x")
    }

    @Test fun amqplib() {
        for (method in listOf("consume", "sendToQueue", "checkQueue")) check("ch.$method('x', cb)", QUEUE to "x")
        for (method in listOf("publish", "checkExchange")) check("$method('x', 'key', msg)", EXCHANGE to "x")
        check("ch.sendToQueue(`orders.created`, body)", QUEUE to "orders.created")
    }

    @Test fun go() {
        check("""ch.Consume("x", "tag", true)""", QUEUE to "x")
        check("""ch.Publish("x", "key", false)""", EXCHANGE to "x")
        check("""ch.PublishWithContext(ctx, "x", "key", false)""", EXCHANGE to "x")
        check("""ch.PublishWithContext(context.WithValue(ctx, k, v), "x", "key", false)""", EXCHANGE to "x")
        check("""Consume("x"); Publish("x")""")
    }

    @Test fun declarations() {
        for (declaration in listOf(
            "queue_declare(queue='x')", "queue_declare('x')", "assertQueue('x')", "QueueDeclare('x', true)",
            "QueueBuilder.durable('x').build()", "QueueBuilder.nonDurable('x')", "new Queue('x', false)", "Queue('x')",
        )) check("consume('x'); $declaration; publish('x')", EXCHANGE to "x")
        for (declaration in listOf(
            "exchange_declare(exchange='x')", "exchange_declare('x')", "assertExchange('x')", "ExchangeDeclare('x')",
            "ExchangeBuilder.topicExchange('x')", "ExchangeBuilder.headersExchange('x')", "TopicExchange('x')",
            "new DirectExchange('x')", "FanoutExchange('x')",
        )) check("publish('x'); $declaration; consume('x')", QUEUE to "x")
    }

    @Test fun skipDynamicOrReserved() {
        for (name in listOf("", " ", "\${name}", "q.{suffix}", "q.%s", "#{q}", "a+b", "\$variable")) {
            check("consume('$name'); publish('$name')")
        }
        check("publish('amq.topic'); consume('amq.queue')", QUEUE to "amq.queue")
        check("consume('x' + id); basic_consume(queue=f'orders.{id}'); publish(variable)")
        check("consume('unterminated")
    }

    @Test fun commentsAndOtherStrings() {
        check("""// consume("x")
            |# publish("x")
            |/* checkQueue("x") */
            |log("consume('x')")
            |consume(/* queue */ 'x') // assertQueue('x')
        """.trimMargin(), QUEUE to "x")
        check("'''consume('x')'''\ncheckExchange('e')", EXCHANGE to "e")
    }
}
