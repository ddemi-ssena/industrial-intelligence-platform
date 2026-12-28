// The Overview's API shapes and fetches (docs/api.md): dashboard summary, machine registry,
// daily trends and recent anomalies.
import { getJson, HttpError, MACHINE_ID } from './liveApi'

export type LiveSummary = {
  total_events: number
  anomaly_count: number
  last_update: string | null
  machines: { machine_id: string; status: 'online' | 'offline' }[]
}

export type HistorySummary = {
  reading_count: number
  anomaly_count: number
  failure_event_count: number
  day_count: number
  first_reading: string | null
  last_reading: string | null
  updated_at: string
}

export type Summary = {
  live: LiveSummary | null
  history: HistorySummary | null
  errors: { live?: string; history?: string }
}

export type Machine = {
  machine_id: string
  name: string
  source: string
  simulated: boolean
}

export type TrendDay = {
  machine_id: string
  date: string
  reading_count: number
  first_reading: string
  last_reading: string
  max_gap_seconds: number | null
  in_failure_window: boolean
  anomaly_count: number
  avg_oil_temperature: number | null
  avg_motor_current: number | null
  avg_reservoirs: number | null
  comp_on_ratio: number | null
}

export type Trends = { items: TrendDay[]; updated_at: string }

export type Anomaly = {
  anomaly_id: string
  event_id: string
  machine_id: string
  timestamp: string
  score: number
  model_name: string
  model_version: string
}

export type AnomalyPage = { items: Anomaly[]; next_cursor: string | null }

function isSummary(body: unknown): body is Summary {
  return Boolean(body && typeof body === 'object' && 'errors' in body && 'live' in body)
}

/** The summary; a 503 has the same body (both parts missing), so it is returned, not thrown. */
export async function fetchSummary(): Promise<Summary> {
  try {
    return await getJson<Summary>('/api/dashboard/summary')
  } catch (error) {
    if (error instanceof HttpError && error.status === 503 && isSummary(error.body)) {
      return error.body
    }
    throw error
  }
}

export async function fetchMachines(): Promise<Machine[]> {
  return (await getJson<{ items: Machine[] }>('/api/machines')).items
}

const NOT_BUILT = 'analytics not built; run the ELT chain'

/** The trends' 503 when the marts were never built: a state of its own, not an error. */
export function isNotBuilt(error: unknown): boolean {
  return error instanceof HttpError && error.status === 503 && error.message.endsWith(NOT_BUILT)
}

export function fetchTrends(machineId = MACHINE_ID): Promise<Trends> {
  return getJson<Trends>(`/api/analytics/trends?machine_id=${encodeURIComponent(machineId)}`)
}

export function fetchRecentAnomalies(limit: number): Promise<AnomalyPage> {
  return getJson<AnomalyPage>(`/api/anomalies?limit=${limit}`)
}

/**
 * A fetched summary, keeping each live counter that deltas have already moved past (F-19):
 * both counters only grow within one state version.
 */
export function mergeSummary(current: Summary | null, fetched: Summary): Summary {
  if (!current?.live || !fetched.live) return fetched
  return {
    ...fetched,
    live: {
      ...fetched.live,
      total_events: Math.max(current.live.total_events, fetched.live.total_events),
      anomaly_count: Math.max(current.live.anomaly_count, fetched.live.anomaly_count),
    },
  }
}
