package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.*
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.util.Locale
import kotlin.math.*

@Serializable data class QueueRow(val key: String, val name: String, val vhost: String, val messages: Long, val ready: Long, val unacked: Long, val consumers: Long, val state: String, val publishRate: Double, val deliverRate: Double, val isDlq: Boolean,
    /** SQS: ApproximateNumberOfMessagesDelayed. */ val delayed: Long? = null,
    /** SQS has no consumer count: never treat the queue as stalled. */ val consumersUnknown: Boolean? = null,
    val sqs: io.github.slg1119.rabbitmq.sqs.SqsQueueInfo? = null)
@Serializable data class NodeRow(val name: String, val running: Boolean, val memUsed: Long, val memLimit: Long, val memAlarm: Boolean, val diskFree: Long, val diskFreeLimit: Long, val diskAlarm: Boolean, val uptimeMs: Long? = null)
@Serializable data class Totals(val messages: Long = 0, val ready: Long = 0, val unacked: Long = 0, val publishRate: Double = 0.0, val deliverRate: Double = 0.0, val consumers: Long = 0)
@Serializable data class Objects(val queues: Long = 0, val connections: Long = 0, val channels: Long = 0, val exchanges: Long = 0)
@Serializable data class QueueCount(val queues: Int = 0, val messages: Long = 0)
@Serializable data class HistoryPoint(val at: Long, val messages: Long, val ready: Long, val unacked: Long)
@Serializable data class WatchEntry(val vhost: String, val name: String, val warnAt: Long? = null, val dangerAt: Long? = null)
@Serializable data class WatchedQueue(val vhost: String, val name: String, val key: String, val row: QueueRow?, val value: Long?, val level: String, val reasons: List<String>, val spark: List<Double>, val warnAt: Long? = null, val dangerAt: Long? = null)
@Serializable data class Snapshot(
    val status: String = "idle",
    val error: String? = null,
    val url: String,
    val fetchedAt: Long = 0,
    val cluster: String? = null,
    val version: String? = null,
    val totals: Totals = Totals(),
    val objects: Objects = Objects(),
    val nodes: List<NodeRow> = emptyList(),
    val queues: List<QueueRow> = emptyList(),
    val queueCount: Int = 0,
    val dlq: QueueCount = QueueCount(),
    val stalled: QueueCount = QueueCount(),
    val level: String = "ok",
    val reasons: List<String> = emptyList(),
    val history: List<HistoryPoint> = emptyList(),
    val metric: String = DEFAULT_CONFIG.metric,
    val watched: List<WatchedQueue> = emptyList(),
    val trends: Trends? = null,
    val profile: SnapshotProfile? = null,
    /** "rabbitmq" or "sqs"; null before the first poll means RabbitMQ. */
    val broker: String? = null,
    val capabilities: io.github.slg1119.rabbitmq.broker.Capabilities? = null,
)
const val MAX_QUEUES = 300
const val MAX_HISTORY = 60
val EMPTY_TOTALS = Totals()
fun emptySnapshot(url: String) = Snapshot(url = url)
@Serializable data class Rate(val rate: Double? = null)
@Serializable data class MessageStats(val publish_details: Rate? = null, val deliver_get_details: Rate? = null)
@Serializable data class RawQueue(
    val name: String? = null, val vhost: String? = null, val messages: Long? = null,
    val messages_ready: Long? = null, val messages_unacknowledged: Long? = null,
    val consumers: Long? = null, val state: String? = null, val arguments: JsonObject? = null,
    val message_stats: MessageStats? = null,
    /** SQS only. */ val messages_delayed: Long? = null,
    /** SQS only. */ val sqs: io.github.slg1119.rabbitmq.sqs.SqsQueueInfo? = null,
)
@Serializable data class RawNode(val name: String? = null, val running: Boolean? = null, val mem_used: Long? = null, val mem_limit: Long? = null, val mem_alarm: Boolean? = null, val disk_free: Long? = null, val disk_free_limit: Long? = null, val disk_free_alarm: Boolean? = null, val uptime: Long? = null)
@Serializable data class RawOverview(val cluster_name: String? = null, val rabbitmq_version: String? = null, val object_totals: Objects? = null)
@Serializable data class RawData(val overview: RawOverview, val queues: List<RawQueue>, val nodes: List<RawNode>)
private fun safeRegex(source: String) = if (source.isBlank()) null else runCatching { Regex(source, RegexOption.IGNORE_CASE) }.getOrNull()
fun buildRows(queues: List<RawQueue>, config: Config, filtered: Boolean = true): List<QueueRow> {
    val filter = if (filtered) safeRegex(config.queueFilter) else null
    val dlq = safeRegex(config.dlqPattern)
    // The routing key names a queue only through the default exchange; through a named DLX it is
    // just a key (often the source queue's own name), so those targets are left to the name pattern.
    val targets = queues.mapNotNull { q ->
        val key = (q.arguments?.get("x-dead-letter-routing-key") as? JsonPrimitive)?.takeIf { it.isString && it.content.isNotEmpty() }?.content ?: return@mapNotNull null
        val dlx = q.arguments?.get("x-dead-letter-exchange") as? JsonPrimitive
        if (key == q.name || (dlx != null && dlx.content.isNotEmpty())) null else "${q.vhost ?: "/"}|$key"
    }.toSet()
    return queues.mapNotNull { q ->
        val name = q.name.orEmpty()
        val vhost = q.vhost ?: "/"
        if (filtered && config.vhost.isNotEmpty() && vhost != config.vhost) return@mapNotNull null
        if (filter != null && !filter.containsMatchIn(name)) return@mapNotNull null
        val key = "$vhost|$name"
        QueueRow(key, name, vhost, q.messages ?: 0, q.messages_ready ?: 0, q.messages_unacknowledged ?: 0, q.consumers ?: 0,
            q.state ?: "unknown", q.message_stats?.publish_details?.rate ?: 0.0, q.message_stats?.deliver_get_details?.rate ?: 0.0, key in targets || dlq?.containsMatchIn(name) == true,
            delayed = q.sqs?.let { q.messages_delayed ?: 0 }, consumersUnknown = q.sqs?.let { true }, sqs = q.sqs)
    }
}
val RANK = mapOf("ok" to 0, "warning" to 1, "danger" to 2)
val METRIC_LABEL = mapOf("messages" to "Messages", "ready" to "Ready", "unacked" to "Unacked")
data class Evaluation(val level: String, val reasons: List<String>)
fun evaluate(s: Snapshot, config: Config): Evaluation {
    var level = "ok"; val reasons = mutableListOf<String>()
    fun raise(to: String, reason: String) { if (RANK.getValue(to) > RANK.getValue(level)) level = to; reasons.add(reason) }
    for (node in s.nodes) {
        if (!node.running) raise("danger", "Node ${node.name} is not running")
        if (node.memAlarm) raise("danger", "Memory alarm on ${node.name}")
        if (node.diskAlarm) raise("danger", "Disk alarm on ${node.name}")
    }
    val value = when(config.metric) {"ready" -> s.totals.ready; "unacked" -> s.totals.unacked; else -> s.totals.messages}
    val label = METRIC_LABEL.getValue(config.metric)
    if(config.dangerAt > 0 && value >= config.dangerAt) raise("danger", "$label ${formatInt(value)} ≥ ${formatInt(config.dangerAt)}")
    else if(config.warnAt > 0 && value >= config.warnAt) raise("warning", "$label ${formatInt(value)} ≥ ${formatInt(config.warnAt)}")
    if(config.warnOnDlq && s.dlq.messages > 0) raise("warning", "${formatInt(s.dlq.messages)} messages in ${plural(s.dlq.queues, "DLQ")}")
    if(config.warnOnStalled && s.stalled.queues > 0) raise("warning", "${plural(s.stalled.queues, "queue")} with no consumer hold ${formatInt(s.stalled.messages)} messages")
    return Evaluation(level,reasons)
}
fun summarize(raw: RawData, config: Config, previous: List<HistoryPoint>, now: Long): Snapshot {
    val rows = buildRows(raw.queues, config).sortedWith(compareByDescending<QueueRow> { it.messages }.thenBy { it.name })
    val totals = Totals(rows.sumOf { it.messages }, rows.sumOf { it.ready }, rows.sumOf { it.unacked }, rows.sumOf { it.publishRate }, rows.sumOf { it.deliverRate }, rows.sumOf { it.consumers })
    val dlq = rows.filter { it.isDlq && it.messages > 0 }
    val stalled = rows.filter { !it.isDlq && it.messages > 0 && it.consumers == 0L && it.consumersUnknown != true }
    val nodes = raw.nodes.map { NodeRow(it.name ?: "unknown", it.running != false, it.mem_used ?: 0, it.mem_limit ?: 0, it.mem_alarm == true, it.disk_free ?: 0, it.disk_free_limit ?: 0, it.disk_free_alarm == true, it.uptime) }
    val s = Snapshot("ok", null, config.url, now, raw.overview.cluster_name, raw.overview.rabbitmq_version, totals, raw.overview.object_totals ?: Objects(), nodes, rows.take(MAX_QUEUES), rows.size, QueueCount(dlq.size,dlq.sumOf{it.messages}),QueueCount(stalled.size,stalled.sumOf{it.messages}),history=(previous+HistoryPoint(now,totals.messages,totals.ready,totals.unacked)).takeLast(MAX_HISTORY),metric=config.metric)
    val evaluation = evaluate(s,config)
    return s.copy(level=evaluation.level,reasons=evaluation.reasons)
}
fun errorSnapshot(previous: Snapshot, url: String, error: String, now: Long) = previous.copy(status="error", url=url, error=error, fetchedAt=now, level="danger", reasons=listOf(error))
fun formatInt(n: Number) = String.format(Locale.US, "%,d", floor(n.toDouble()+0.5).toLong())
fun plural(n: Number, word: String) = "${formatInt(n)} $word${if(n.toDouble()==1.0) "" else "s"}"
fun formatCompact(n: Number): String {
    val d=n.toDouble()
    fun fmt(v:Double,s:String)=if(v>=100) "${round(v).toLong()}$s" else "${String.format(Locale.US,"%.1f",v).removeSuffix(".0")}$s"
    return when { abs(d)>=1e9 -> fmt(d/1e9,"B"); abs(d)>=1e6 -> fmt(d/1e6,"M"); abs(d)>=1e3 -> fmt(d/1e3,"k"); else -> formatInt(n) }
}
fun formatRate(n:Number)=if(n.toDouble()<10) "${String.format(Locale.US,"%.1f",n.toDouble()).removeSuffix(".0")}/s" else "${formatCompact(n)}/s"
fun formatBytes(n:Number):String { val units=listOf("B","KB","MB","GB","TB");var v=n.toDouble();var i=0;while(v>=1024&&i<4){v/=1024;i++};return "${if(i==0) n.toString() else String.format(Locale.US,"%.1f",v)} ${units[i]}" }
fun sparkline(values:List<Number>):String { if(values.isEmpty())return "";val d=values.map{it.toDouble()};val min=d.min();val span=d.max()-min;return d.map{"▁▂▃▄▅▆▇█"[if(span==0.0)0 else round((it-min)/span*7).toInt()]}.joinToString("") }
fun hostOf(url:String)=runCatching{java.net.URI.create(url).authority?.substringAfterLast('@')?:url}.getOrDefault(url)

typealias Level = String
typealias ThresholdMetric = String
typealias TrendMetric = String
typealias TrendRangeId = String
val TREND_METRICS = listOf("messages","ready","unacked","publishRate","deliverRate")
val TREND_RANGES = mapOf("5m" to 300_000L, "1h" to 3_600_000L, "24h" to 86_400_000L)
@Serializable data class TrendPoint(val at:Long,val messages:Long,val ready:Long,val unacked:Long,val publishRate:Double,val deliverRate:Double,val consumers:Long)
@Serializable data class TrendSeries(val values:List<Double>,val min:Double,val max:Double,val first:Double,val current:Double)
@Serializable data class TrendRange(val from:Long,val to:Long,val points:Int,val series:Map<TrendMetric,TrendSeries>)
typealias Trends = Map<TrendRangeId,TrendRange>
@Serializable data class DetectedProfile(val id:String,val name:String,val url:String,val username:String,val vhost:String,val workspace:String,val files:List<String>,val source:String)
@Serializable data class SnapshotProfile(val id:String,val name:String,val kind:String,val url:String,val username:String,val vhost:String,val readOnly:Boolean,val pinned:Boolean,val detected:DetectedProfile?=null)
const val STATUS_TEXT_MAX=48
private fun shortName(name:String,max:Int=22)=if(name.length<=max)name else name.take(max-1)+"…"
fun watchedText(watched:List<WatchedQueue>,dlqPart:String?):String {
    val items=watched.map{"${shortName(it.name)} ${it.value?.let(::formatCompact)?:"—"}"}
    for(shown in items.size downTo 1){
        val parts=items.take(shown).toMutableList()
        if(shown<items.size)parts.add("+${items.size-shown} more")
        if(dlqPart!=null)parts.add(dlqPart)
        val text=parts.joinToString(" · ")
        if(text.length<=STATUS_TEXT_MAX)return text
    }
    if(items.isEmpty())return ""
    val rest=if(items.size>1)" · +${items.size-1} more" else ""
    return "${shortName(watched[0].name,max(8,STATUS_TEXT_MAX-rest.length-8))} ${items[0].substringAfterLast(' ')}$rest"
}
fun statusBarState(s:Snapshot):StatusBarState {
    if(s.status=="idle")return StatusBarState("RabbitMQ…","neutral","Connecting to ${hostOf(s.url)}".take(256))
    if(s.status=="error")return StatusBarState("RabbitMQ down","danger","RabbitMQ ${hostOf(s.url)}\n${s.error?:"unreachable"}\nClick to open the RabbitMQ panel".take(256))
    val dlqPart=if(s.dlq.messages>0)"DLQ ${formatCompact(s.dlq.messages)}" else null
    val text=if(s.watched.isNotEmpty())watchedText(s.watched,dlqPart) else buildList {
        add("${formatCompact(s.totals.messages)} msgs")
        if(s.totals.publishRate>0||s.totals.deliverRate>0)add("↑${formatRate(s.totals.publishRate)} ↓${formatRate(s.totals.deliverRate)}")
        if(dlqPart!=null)add(dlqPart)
    }.joinToString(" · ")
    val top=s.queues.filter{it.messages>0}.take(5).map{"  ${it.name}  ${formatInt(it.messages)}"}
    val watched=s.watched.map{w->w.row?.let{"  ${w.name}  R ${formatCompact(it.ready)} · U ${formatCompact(it.unacked)} · C ${it.consumers}"}?:"  ${w.name}  missing"}
    val lines=buildList {
        if(watched.isNotEmpty()){add("Watched:");addAll(watched)}
        add("RabbitMQ ${s.cluster.orEmpty()}${s.version?.let{" ($it)"}.orEmpty()} · ${hostOf(s.url)}")
        add("Messages ${formatInt(s.totals.messages)} — ready ${formatInt(s.totals.ready)}, unacked ${formatInt(s.totals.unacked)}")
        add("In ${formatRate(s.totals.publishRate)} · Out ${formatRate(s.totals.deliverRate)}")
        add("${plural(s.queueCount,"queue")} · ${plural(s.totals.consumers,"consumer")} · ${plural(s.objects.connections,"connection")}")
        addAll(s.reasons.map{"⚠ $it"})
        if(top.isNotEmpty()){add("Top queues:");addAll(top)}
        add("Click to open the RabbitMQ panel")
    }
    return StatusBarState(text,if(s.level=="ok")"success" else s.level,lines.joinToString("\n").take(256))
}
