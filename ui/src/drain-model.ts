// Pure queue-depth forecast; rates are messages per second, timestamps are milliseconds.
import type { TrendPoint } from './model'

export type DrainSample = Pick<TrendPoint, 'ready' | 'unacked' | 'publishRate' | 'deliverRate'> & { t: number }
export type DrainEstimate =
  | { kind: 'empty' }
  | { kind: 'draining'; etaMs: number; confidence: 'low' | 'high' }
  | { kind: 'growing'; perMinute: number }
  | { kind: 'steady' }
  | { kind: 'unknown' }

const MINUTE = 60_000
const depth = (sample: DrainSample) => sample.ready + sample.unacked

/** Forecast from the supplied recent window, weighting observed depth over reported rates. */
export function estimateDrain(samples: readonly DrainSample[], now: number): DrainEstimate {
  const points = samples.filter(s => Number.isFinite(s.t) && s.t <= now && Number.isFinite(depth(s)))
    .sort((a, b) => a.t - b.t)
  const last = points[points.length - 1]
  if (!last) return { kind: 'unknown' }
  const current = depth(last)
  if (current === 0) return { kind: 'empty' }
  if (points.length < 2 || points[0].t === last.t) return { kind: 'unknown' }

  const times = points.map(s => (s.t - last.t) / MINUTE)
  const meanTime = times.reduce((a, b) => a + b, 0) / points.length
  const meanDepth = points.reduce((sum, s) => sum + depth(s), 0) / points.length
  let covariance = 0, variance = 0
  for (let i = 0; i < points.length; i++) {
    const x = times[i] - meanTime
    covariance += x * (depth(points[i]) - meanDepth)
    variance += x * x
  }
  const observed = covariance / variance
  const noise = Math.max(1, current * 0.01)
  if (Math.abs(observed) < noise) return { kind: 'steady' }

  const rate = points.reduce((sum, s) => sum + (s.publishRate - s.deliverRate) * 60, 0) / points.length
  // Blend only when the estimates broadly agree. Deliveries are not necessarily acknowledgements.
  const agree = Number.isFinite(rate) && Math.sign(rate) === Math.sign(observed) &&
    Math.abs(rate - observed) <= Math.abs(observed) * 0.5
  const slope = agree ? (observed * 3 + rate) / 4 : observed
  if (Math.abs(slope) < noise) return { kind: 'steady' }
  if (slope > 0) return { kind: 'growing', perMinute: slope }
  const etaMs = Math.max(0, current / -slope * MINUTE - (now - last.t))
  return { kind: 'draining', etaMs, confidence: agree && points.length >= 3 ? 'high' : 'low' }
}

export function formatDrain(estimate: DrainEstimate): string {
  switch (estimate.kind) {
    case 'empty': return 'empty'
    case 'unknown': return '—'
    case 'steady': return 'steady'
    case 'growing': return `growing +${Math.round(estimate.perMinute)}/min`
    case 'draining': {
      const minutes = Math.max(1, Math.round(estimate.etaMs / MINUTE))
      return minutes < 60 ? `empty in ~${minutes} min` : `empty in ~${Math.round(minutes / 60)} h`
    }
  }
}
