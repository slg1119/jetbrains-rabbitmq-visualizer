package io.github.slg1119.rabbitmq.domain
import io.github.slg1119.rabbitmq.core.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
class ModelTest {
    private val raw = RawData(RawOverview(), listOf(
        RawQueue("jobs","/",20,18,2,0,arguments=buildJsonObject{put("x-dead-letter-routing-key","failed")}),
        RawQueue("failed","/",4),RawQueue("jobs.dlq","/",5),RawQueue("jobs","other",100)
    ),emptyList())
    @Test fun `summarizes filtered queues, DLQs and stalled messages`() {
        val s=summarize(raw,DEFAULT_CONFIG.copy(vhost="/"),emptyList(),1)
        assertEquals(29L,s.totals.messages);assertEquals(18L,s.totals.ready);assertEquals(2L,s.totals.unacked)
        assertEquals(listOf("jobs","jobs.dlq","failed"),s.queues.map{it.name})
        assertEquals(QueueCount(2,9),s.dlq);assertEquals(QueueCount(1,20),s.stalled)
        assertEquals(1,summarize(raw,DEFAULT_CONFIG.copy(vhost="/",queueFilter="^jobs$"),emptyList(),2).queueCount)
        assertEquals(MAX_HISTORY,summarize(raw,DEFAULT_CONFIG,List(MAX_HISTORY){HistoryPoint(it.toLong(),0,0,0)},100).history.size)
    }
    @Test fun `thresholds, alarms and status bar`() {
        val idle=emptySnapshot(DEFAULT_CONFIG.url)
        assertEquals("neutral",statusBarState(idle).tone)
        assertEquals("RabbitMQ down",statusBarState(errorSnapshot(idle,idle.url,"offline",1)).text)
        assertEquals("success",statusBarState(summarize(raw,DEFAULT_CONFIG.copy(warnOnDlq=false),emptyList(),1)).tone)
        assertEquals("warning",statusBarState(summarize(raw,DEFAULT_CONFIG,emptyList(),1)).tone)
        assertEquals("danger",summarize(raw,DEFAULT_CONFIG.copy(dangerAt=100),emptyList(),1).level)
        assertEquals("danger",summarize(raw.copy(nodes=listOf(RawNode(mem_alarm=true))),DEFAULT_CONFIG,emptyList(),1).level)
        assertEquals("warning",summarize(raw,DEFAULT_CONFIG.copy(warnOnDlq=false,warnOnStalled=true),emptyList(),1).level)
    }
    @Test fun `formats counts, rates and history`() {
        assertEquals("11.3k",formatCompact(11319));assertEquals("950",formatCompact(950));assertEquals("1.3/s",formatRate(1.25));assertEquals("▁█",sparkline(listOf(0,7)))
    }
    @Test fun `a named DLX routing key that repeats the queue name does not make it a DLQ`() {
        fun args(dlx:String,key:String)=buildJsonObject{put("x-dead-letter-exchange",dlx);put("x-dead-letter-routing-key",key)}
        val rows=buildRows(listOf(
            RawQueue("orders.created","/",9,arguments=args("orders.dlx","orders.created")),
            RawQueue("email.send","/",3,arguments=args("notify.dlx","emails")),RawQueue("emails","/",1),
            RawQueue("jobs","/",2,arguments=args("","jobs.failed")),RawQueue("jobs.failed","/",1)
        ),DEFAULT_CONFIG.copy(dlqPattern=""))
        assertEquals(listOf("jobs.failed"),rows.filter{it.isDlq}.map{it.name})
    }
}
