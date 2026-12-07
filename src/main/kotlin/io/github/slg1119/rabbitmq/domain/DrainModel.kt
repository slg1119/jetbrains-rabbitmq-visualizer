package io.github.slg1119.rabbitmq.domain

import kotlin.math.*

data class DrainSample(val t: Double, val ready: Double, val unacked: Double, val publishRate: Double, val deliverRate: Double)
sealed interface DrainEstimate {
    data object Empty : DrainEstimate
    data object Unknown : DrainEstimate
    data object Steady : DrainEstimate
    data class Growing(val perMinute: Double) : DrainEstimate
    data class Draining(val etaMs: Double, val confidence: String) : DrainEstimate
}

fun estimateDrain(samples: List<DrainSample>, now: Double): DrainEstimate {
    fun depth(s: DrainSample) = s.ready + s.unacked
    val points = samples.filter { it.t.isFinite() && it.t <= now && depth(it).isFinite() }.sortedBy { it.t }
    val last = points.lastOrNull() ?: return DrainEstimate.Unknown
    val current = depth(last)
    if (current == 0.0) return DrainEstimate.Empty
    if (points.size < 2 || points.first().t == last.t) return DrainEstimate.Unknown
    val times = points.map { (it.t - last.t) / 60000 }
    val meanTime = times.average()
    val meanDepth = points.map(::depth).average()
    val observed = points.indices.sumOf { (times[it] - meanTime) * (depth(points[it]) - meanDepth) } /
        times.sumOf { (it - meanTime).pow(2) }
    val noise = max(1.0, current * .01)
    if (abs(observed) < noise) return DrainEstimate.Steady
    val rate = points.map { (it.publishRate - it.deliverRate) * 60 }.average()
    val agree = rate.isFinite() && sign(rate) == sign(observed) && abs(rate - observed) <= abs(observed) * .5
    val slope = if (agree) (observed * 3 + rate) / 4 else observed
    if (abs(slope) < noise) return DrainEstimate.Steady
    if (slope > 0) return DrainEstimate.Growing(slope)
    return DrainEstimate.Draining(max(0.0, current / -slope * 60000 - (now - last.t)), if (agree && points.size >= 3) "high" else "low")
}

fun formatDrain(estimate: DrainEstimate): String = when (estimate) {
    DrainEstimate.Empty -> "empty"
    DrainEstimate.Unknown -> "—"
    DrainEstimate.Steady -> "steady"
    is DrainEstimate.Growing -> "growing +${estimate.perMinute.roundToLong()}/min"
    is DrainEstimate.Draining -> {
        val minutes = max(1, (estimate.etaMs / 60000).roundToLong())
        if (minutes < 60) "empty in ~$minutes min" else "empty in ~${(minutes / 60.0).roundToLong()} h"
    }
}
