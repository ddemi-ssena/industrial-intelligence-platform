// Pure geometry for the Overview's SVG charts: a UTC calendar-day x scale, linear y scale with
// rounded ticks, and the runs of consecutive days a line may connect.

export type DayPoint = { date: string; value: number | null }

const DAY_MS = 86_400_000

/** Days since the epoch of a `YYYY-MM-DD` UTC date. */
export function dayNumber(date: string): number {
  return Math.round(Date.parse(`${date}T00:00:00Z`) / DAY_MS)
}

/**
 * Runs of points on consecutive calendar days, skipping missing values. A line is drawn only
 * within a run, so a gap in the data stays a gap; a run of one is drawn as a dot.
 */
export function runs(points: DayPoint[]): DayPoint[][] {
  const result: DayPoint[][] = []
  let run: DayPoint[] = []
  let previous: number | null = null
  for (const point of points) {
    if (point.value === null) {
      if (run.length) result.push(run)
      run = []
      previous = null
      continue
    }
    const day = dayNumber(point.date)
    if (previous !== null && day - previous !== 1 && run.length) {
      result.push(run)
      run = []
    }
    run.push(point)
    previous = day
  }
  if (run.length) result.push(run)
  return result
}

/** About `count` evenly spaced round ticks covering [min, max]. */
export function niceTicks(min: number, max: number, count = 4): number[] {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return []
  if (min === max) {
    const pad = Math.abs(min) * 0.1 || 1
    return niceTicks(min - pad, max + pad, count)
  }
  const raw = (max - min) / count
  const magnitude = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 2.5, 5, 10].map((m) => m * magnitude).find((s) => s >= raw) ?? raw
  const ticks: number[] = []
  for (let t = Math.floor(min / step) * step; t <= max + step * 1e-9; t += step) {
    ticks.push(Number(t.toFixed(10)))
  }
  if (ticks[ticks.length - 1] < max) ticks.push(ticks[ticks.length - 1] + step)
  return ticks
}

export function linear(domain: [number, number], range: [number, number]) {
  const [d0, d1] = domain
  const [r0, r1] = range
  const span = d1 - d0 || 1
  return (value: number) => r0 + ((value - d0) / span) * (r1 - r0)
}

/** The first day of each month inside [first, last], as `YYYY-MM-DD`, for axis labels. */
export function monthStarts(first: string, last: string): string[] {
  const end = dayNumber(last)
  const date = new Date(`${first}T00:00:00Z`)
  date.setUTCDate(1)
  const result: string[] = []
  while (true) {
    const day = date.toISOString().slice(0, 10)
    if (dayNumber(day) > end) break
    if (dayNumber(day) >= dayNumber(first)) result.push(day)
    date.setUTCMonth(date.getUTCMonth() + 1)
  }
  return result
}

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']

export function monthLabel(date: string): string {
  return `${MONTHS[Number(date.slice(5, 7)) - 1]} ${date.slice(0, 4)}`
}

export function formatNumber(value: number, digits: number): string {
  return value.toLocaleString('en-US', { maximumFractionDigits: digits })
}
