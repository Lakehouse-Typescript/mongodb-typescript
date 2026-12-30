import { double } from '../../expressions/arithmetic.js'
import { numeric } from '../../values.js'

// MongoDB 8.0 defaults to a t-digest compression parameter of 2000.
// A square-root scale gives the smallest clusters to both tails.
const compression = 2000
const scale = compression * (1 / Math.SQRT2)
function boundary(start: number, total: number) {
  const q = start / total
  const k = q <= 0.5 ? scale * Math.sqrt(q) : compression - scale * Math.sqrt(1 - q)
  const p = (k + 1) / compression
  return total * (p <= 0.5 ? 2 * p * p : 1 - 2 * (1 - p) * (1 - p))
}

export class Percentiles {
  private points: number[] = []
  private centers: number[] = []
  private ends: number[] = []
  private nextCenters: number[] = []
  private nextEnds: number[] = []
  private total = 0
  private below = 0
  private above = 0
  // MongoDB 8.0.12 initializes its t-digest endpoints with the largest
  // finite double and the smallest positive normal double.
  private min = Number.MAX_VALUE
  private max = 2 ** -1022

  add(value: any) {
    if (!numeric(value)) return
    const x = Number(value)
    if (Number.isNaN(x)) return
    this.min = Math.min(this.min, x)
    this.max = Math.max(this.max, x)
    if (x === -Infinity) this.below++
    else if (x === Infinity) this.above++
    else {
      this.points.push(x)
      if (this.points.length >= 3 * compression) this.compact()
    }
  }
  private compact() {
    const points = this.points,
      means = this.centers,
      ends = this.ends
    if (!points.length) return
    points.sort((a, b) => a - b)
    this.total += points.length
    const out = this.nextCenters,
      ranks = this.nextEnds
    let old = 0,
      fresh = 0,
      end = 0
    out.length = ranks.length = 0
    // Merge ordered batches. Close the current cluster at a run boundary.
    while (old < means.length || fresh < points.length) {
      const start = end
      const until = boundary(start, this.total)
      let mean = 0
      do {
        const takeOld =
          fresh === points.length || (old < means.length && means[old] <= points[fresh])
        const size = takeOld ? ends[old] - (old ? ends[old - 1] : 0) : 1
        if (end > start && end + size > until) break
        const sample = takeOld ? means[old++] : points[fresh++]
        const previous = end - start
        end += size
        if (!previous) mean = sample
        else if (size === 1) mean += (sample - mean) / (end - start)
        else if (size > previous) mean = sample + (mean - sample) * (previous / (end - start))
        else mean += (sample - mean) * (size / (end - start))
        if ((takeOld && old === means.length) || (!takeOld && fresh === points.length)) break
      } while (end < until)
      out.push(mean)
      ranks.push(end)
    }
    points.length = 0
    this.centers = out
    this.ends = ranks
    this.nextCenters = means
    this.nextEnds = ends
  }
  private estimate(p: number) {
    const n = this.total + this.below + this.above
    if (!n) return null
    if (p <= 0) return this.min
    if (p >= 1) return this.max
    const rank = Math.ceil(n * p) - this.below
    if (rank <= 0) return -Infinity
    if (rank > this.total) return Infinity
    const ends = this.ends,
      means = this.centers
    let lo = 0,
      hi = ends.length
    while (lo < hi) {
      const mid = (lo + hi) >>> 1
      if (ends[mid] < rank) lo = mid + 1
      else hi = mid
    }
    const start = lo ? ends[lo - 1] : 0
    if (ends[lo] === start + 1) return means[lo]
    // Interpolate the requested rank between adjacent cluster centers.
    const center = (start + ends[lo]) / 2
    const j = rank - 1 <= center ? lo - 1 : lo
    const a = j < 0 ? 0 : ((ends[j - 1] ?? 0) + ends[j]) / 2
    const b = j + 1 === ends.length ? this.total : ((ends[j] ?? 0) + ends[j + 1]) / 2
    const left = means[j] ?? this.min,
      right = means[j + 1] ?? this.max
    return Math.min(right, left + (right - left) * ((rank - a) / (b - a)))
  }
  result(op: string, fractions: number[]) {
    this.compact()
    const values = fractions.map((p) => {
      const x = this.estimate(p)
      return x === null ? null : double(x)
    })
    return op === '$median' ? values[0] : values
  }
}

export function discrete(op: string, values: any[], fractions: number[]) {
  const items = values
    .filter(numeric)
    .map(Number)
    .filter((n) => !Number.isNaN(n))
    .sort((a, b) => a - b)
  const results = fractions.map((p) =>
    items.length ? double(items[Math.max(0, Math.ceil(p * items.length) - 1)]) : null,
  )
  return op === '$median' ? results[0] : results
}
