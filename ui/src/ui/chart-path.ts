/** Generate a monotone cubic line and its area, closed against the bottom edge. */
export function smoothPath(values: number[], width: number, height: number, opts?: { min?: number; max?: number }): { line: string; area: string } {
  if (!values.length) return { line: '', area: '' }
  const min = opts?.min ?? Math.min(...values)
  const max = opts?.max ?? Math.max(...values)
  const ys = values.map(v => max > min ? height * (1 - Math.max(0, Math.min(1, (v - min) / (max - min)))) : height / 2)
  if (ys.length === 1) ys.push(ys[0])
  const step = width / (ys.length - 1)
  const slopes = ys.slice(1).map((y, i) => y - ys[i])
  // Harmonic mean tangents on a uniform grid; zero at plateaus and extrema.
  const tangents = ys.map((_, i) => {
    if (i === 0) return slopes[0]
    if (i === ys.length - 1) return slopes[i - 1]
    const a = slopes[i - 1], b = slopes[i]
    return a * b <= 0 ? 0 : 2 * a * b / (a + b)
  })
  const n = (v: number) => String(Number(v.toFixed(3)))
  const point = (x: number, y: number) => `${n(x)} ${n(y)}`
  let line = `M ${point(0, ys[0])}`
  for (let i = 0; i < slopes.length; i++) {
    const x = i * step
    line += ` C ${point(x + step / 3, ys[i] + tangents[i] / 3)} ${point(x + 2 * step / 3, ys[i + 1] - tangents[i + 1] / 3)} ${point(x + step, ys[i + 1])}`
  }
  return { line, area: `${line} L ${point(width, height)} L ${point(0, height)} Z` }
}

/** Three equally spaced, human-readable ticks for non-negative metric charts.
 * Use at least +/-10% of the centre (or 1 unit), even for nearly flat data.
 * The centre is snapped onto a 1/2/5 decade step and the range expands if
 * snapping would exclude the data or its padding.
 */
export function niceChartScale(values: readonly number[]): { min: number; max: number; ticks: number[] } {
  const low = values.length ? Math.min(...values) : 0
  const high = values.length ? Math.max(...values) : 0
  const middle = (low + high) / 2
  const radius = Math.max((high-low)*.6, Math.abs(middle)*.1, 1)
  const lower = Math.max(0, middle-radius)
  const upper = middle+radius
  const niceStep = (n: number) => {
    const decade = 10 ** Math.floor(Math.log10(n))
    const ratio = n / decade
    return decade * (ratio <= 1 ? 1 : ratio <= 2 ? 2 : ratio <= 5 ? 5 : 10)
  }
  let step = niceStep(radius)
  let min = Math.max(0, (Math.round(middle/step)-1)*step)
  while (min > lower || min+2*step < upper) {
    step = niceStep(step*1.01)
    min = Math.max(0, (Math.round(middle/step)-1)*step)
  }
  const max = min+2*step
  return {min,max,ticks:[max,min+step,min]}
}
