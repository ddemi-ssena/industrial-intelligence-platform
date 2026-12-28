// The Machine Monitoring page's API shapes, fetches and derived facts (docs/api.md): machine
// details, stored readings one page at a time, the compressor state and the marts health facts.
import { getJson, type Reading } from './liveApi'
import type { TrendDay } from './overviewApi'

export const HISTORY_PAGE = 50

export type MachineDetail = {
  machine_id: string
  name: string
  source: string
  simulated: boolean
  sensors: { analog: string[]; digital: string[] }
  first_reading: string | null
  last_reading: string | null
}

export type ReadingsPage = {
  machine_id: string
  order: 'asc' | 'desc'
  limit: number
  items: Reading[]
  next_cursor: string | null
}

const machinePath = (machineId: string) => `/api/machines/${encodeURIComponent(machineId)}`

export function fetchMachine(machineId: string): Promise<MachineDetail> {
  return getJson<MachineDetail>(machinePath(machineId))
}

/** Newest first; `cursor` is the previous page's `next_cursor`. */
export function fetchReadings(machineId: string, cursor?: string): Promise<ReadingsPage> {
  const query = new URLSearchParams({ order: 'desc', limit: String(HISTORY_PAGE) })
  if (cursor) query.set('cursor', cursor)
  return getJson<ReadingsPage>(`${machinePath(machineId)}/readings?${query.toString()}`)
}

/**
 * The compressor state from `COMP`, the air intake valve signal: active when there is no air
 * intake, so the compressor is off or offloaded (docs/reports/data-profile.md).
 */
export function compressorState(sensors: Record<string, number>): string | null {
  if (sensors.COMP === 0) return 'Under load (air intake open)'
  if (sensors.COMP === 1) return 'Off or offloaded (no air intake)'
  return null
}

/** Mart days overlapping a documented failure interval; `days` are ordered by date. */
export function failureSummary(days: TrendDay[]): { count: number; latest: string | null } {
  const failing = days.filter((d) => d.in_failure_window)
  return { count: failing.length, latest: failing.length ? failing[failing.length - 1].date : null }
}

/** The longest gap between readings on the latest mart day, or `null` without one. */
export function latestGap(days: TrendDay[]): { date: string; seconds: number } | null {
  const last = days[days.length - 1]
  if (!last || last.max_gap_seconds === null) return null
  return { date: last.date, seconds: last.max_gap_seconds }
}
