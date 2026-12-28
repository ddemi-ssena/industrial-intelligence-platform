// The Analytics page's API shapes and logic (docs/api.md): per-sensor statistics, and the daily
// marts rows compared between failure-window days and all other days.
import { getJson } from './liveApi'
import type { TrendDay } from './overviewApi'

export type SensorStat = {
  machine_id: string
  sensor: string
  kind: 'analog' | 'digital'
  reading_count: number
  day_count: number
  min: number
  max: number
  avg: number
  stddev: number | null
}

export type SensorStatsBody = { items: SensorStat[]; updated_at: string }

export function fetchSensorStats(machineId: string): Promise<SensorStatsBody> {
  return getJson<SensorStatsBody>(
    `/api/analytics/sensor-stats?machine_id=${encodeURIComponent(machineId)}`,
  )
}

/** Units of the analog sensors (docs/reports/data-profile.md). */
export const ANALOG_UNITS: Record<string, string> = {
  TP2: 'bar',
  TP3: 'bar',
  H1: 'bar',
  DV_pressure: 'bar',
  Reservoirs: 'bar',
  Oil_temperature: '°C',
  Motor_current: 'A',
}

export type Measure =
  | 'avg_oil_temperature'
  | 'avg_reservoirs'
  | 'avg_motor_current'
  | 'comp_on_ratio'

export type DayGroup = {
  days: number
  readings: number
  means: Record<Measure, number | null>
  /** `null` without readings. Not per day: days hold very different numbers of readings. */
  anomaliesPer1000: number | null
}

/** The mean over the group's readings: daily means weighted by their reading counts. */
function weightedMean(days: TrendDay[], measure: Measure): number | null {
  let sum = 0
  let weight = 0
  for (const day of days) {
    const value = day[measure]
    if (value === null) continue
    sum += value * day.reading_count
    weight += day.reading_count
  }
  return weight ? sum / weight : null
}

function summarize(days: TrendDay[]): DayGroup {
  const readings = days.reduce((n, d) => n + d.reading_count, 0)
  const anomalies = days.reduce((n, d) => n + d.anomaly_count, 0)
  return {
    days: days.length,
    readings,
    means: {
      avg_oil_temperature: weightedMean(days, 'avg_oil_temperature'),
      avg_reservoirs: weightedMean(days, 'avg_reservoirs'),
      avg_motor_current: weightedMean(days, 'avg_motor_current'),
      comp_on_ratio: weightedMean(days, 'comp_on_ratio'),
    },
    anomaliesPer1000: readings ? (anomalies * 1000) / readings : null,
  }
}

/** Days overlapping a documented failure window against all the others. */
export function compareFailureDays(days: TrendDay[]): { failure: DayGroup; other: DayGroup } {
  return {
    failure: summarize(days.filter((d) => d.in_failure_window)),
    other: summarize(days.filter((d) => !d.in_failure_window)),
  }
}
