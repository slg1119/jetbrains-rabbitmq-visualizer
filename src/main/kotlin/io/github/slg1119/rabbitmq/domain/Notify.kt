package io.github.slg1119.rabbitmq.domain

// Port of ui/src/notify.ts: desktop notification rules, pure. The poller calls decide() after every
// poll with the state it returned last time, shows what comes back with host.notify, and keeps the next state.
//
// - A condition must hold for CONFIRM_POLLS consecutive polls before it counts.
// - At most one notification per (kind, queue) per THROTTLE_MS.
// - The first poll after start only records a baseline.

import io.github.slg1119.rabbitmq.core.Config

const val CONFIRM_POLLS = 2
const val THROTTLE_MS = 5 * 60_000L

/** `danger` | `recovered` | `dlq` | `consumers` | `threshold`. */
typealias NotifyKind = String
data class Notification(val kind: NotifyKind, val queue: String, val title: String, val body: String)
data class NotifyPrefs(val notifyLevel: Boolean, val notifyDlq: Boolean, val notifyWatch: Boolean)
fun Config.notifyPrefs(): NotifyPrefs = NotifyPrefs(notifyLevel, notifyDlq, notifyWatch)

/** A value whose changes count only after CONFIRM_POLLS polls in a row. */
data class Debounced<T>(val confirmed: T, val candidate: T?, val count: Int)

data class DlqState(val baseline: Long, val count: Int)
data class WatchNotifyState(val consumers: Debounced<Boolean>?, val level: Debounced<Level>)

data class NotifyState(
    val started: Boolean,
    val level: Debounced<Level>?,
    /** A confirmed danger has not yet been followed by a confirmed ok. */
    val sinceDanger: Boolean,
    /** DLQ total last notified about (or the lowest seen since), and polls it has been exceeded. */
    val dlq: DlqState?,
    /** Per watched queue key: whether it has consumers, and its own threshold level. */
    val watch: Map<String, WatchNotifyState>,
    /** `${kind}|${queue}` → time of the last notification. */
    val sent: Map<String, Long>
)

fun initialNotifyState(): NotifyState = NotifyState(false, null, false, null, emptyMap(), emptyMap())

data class Change<T>(val from: T, val to: T)
data class Step<T>(val next: Debounced<T>, val change: Change<T>?)

private fun <T> step(d: Debounced<T>?, value: T): Step<T> {
    if (d == null) return Step(Debounced(value, null, 0), null)
    if (value == d.confirmed) return Step(Debounced(value, null, 0), null)
    val count = if (value == d.candidate) d.count + 1 else 1
    if (count >= CONFIRM_POLLS) return Step(Debounced(value, null, 0), Change(d.confirmed, value))
    return Step(Debounced(d.confirmed, value, count), null)
}

data class Decision(val notifications: List<Notification>, val state: NotifyState)

fun decide(state: NotifyState, s: Snapshot, now: Long, prefs: NotifyPrefs): Decision {
    if (s.status == "idle") return Decision(emptyList(), state)
    val first = !state.started
    val sent = LinkedHashMap(state.sent)
    val out = mutableListOf<Notification>()
    /** Records and returns true when (kind, queue) is enabled, not first poll and not throttled. */
    fun emit(enabled: Boolean, n: Notification): Boolean {
        if (!enabled || first) return false
        val key = "${n.kind}|${n.queue}"
        val last = sent[key]
        if (last != null && now - last < THROTTLE_MS) return false
        sent[key] = now
        out.add(n)
        return true
    }

    // Overall level (an unreachable broker is danger too).
    val level = step(state.level, s.level)
    var sinceDanger = state.sinceDanger
    val change = level.change
    if (change != null) {
        if (change.to == "danger") {
            sinceDanger = true
            emit(prefs.notifyLevel, Notification("danger", "", if (s.status == "error") "RabbitMQ is down" else "Queue Visualizer: critical queue depth", s.reasons.take(3).joinToString("\n").ifEmpty { hostOf(s.url) }))
        } else if (change.to == "ok" && sinceDanger) {
            sinceDanger = false
            emit(prefs.notifyLevel, Notification("recovered", "", "Queue Visualizer: queues recovered", "All clear on ${hostOf(s.url)}"))
        }
    }

    var dlq = state.dlq
    var watch = state.watch
    if (s.status == "ok") {
        // Dead letters: the total rose above the baseline for CONFIRM_POLLS polls in a row.
        val total = s.dlq.messages
        val current = dlq
        if (current == null) dlq = DlqState(total, 0)
        else if (total > current.baseline) {
            val count = current.count + 1
            dlq = DlqState(current.baseline, count)
            if (count >= CONFIRM_POLLS) {
                val shown = emit(prefs.notifyDlq, Notification("dlq", "", "Queue Visualizer: dead letters", "+${formatInt(total - current.baseline)} dead-lettered, ${formatInt(total)} in ${plural(s.dlq.queues, "DLQ")}"))
                // Throttled: keep the old baseline so the rise is reported once the window passes.
                if (shown || !prefs.notifyDlq || first) dlq = DlqState(total, 0)
            }
        } else dlq = DlqState(total, 0)

        // Watched queues: consumers dropping to 0, and each queue's own threshold level rising.
        val nextWatch = LinkedHashMap<String, WatchNotifyState>()
        for (w in s.watched) {
            val previous = watch[w.key]
            val row = w.row
            if (row == null) {
                if (previous != null) nextWatch[w.key] = previous
                continue
            }
            // With a row, a watched queue's level comes from its own thresholds only.
            val consumers = step(previous?.consumers, row.consumers > 0)
            val lvl = step(previous?.level, w.level)
            nextWatch[w.key] = WatchNotifyState(consumers.next, lvl.next)
            if (consumers.change != null && consumers.change.to == false) {
                emit(prefs.notifyWatch, Notification("consumers", w.key, "Queue Visualizer: ${w.name} has no consumers", "${formatInt(row.ready)} ready · vhost ${w.vhost}"))
            }
            val lc = lvl.change
            if (lc != null && RANK.getValue(lc.to) > RANK.getValue(lc.from)) {
                emit(prefs.notifyWatch, Notification("threshold", w.key, "Queue Visualizer: ${w.name} ${if (lc.to == "danger") "critical" else "warning"}", w.reasons.joinToString("\n")))
            }
        }
        watch = nextWatch
    }

    return Decision(out, NotifyState(true, level.next, sinceDanger, dlq, watch, sent))
}
