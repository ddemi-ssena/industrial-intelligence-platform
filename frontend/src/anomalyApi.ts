// The Anomaly Detection page's API shapes and logic (docs/api.md): anomaly records one page at a
// time, the model registry's versions, and the merge that keeps the list in the API's order.
import { type AnomalyEvent, getJson, HttpError } from './liveApi'
import type { Anomaly } from './overviewApi'

export const ANOMALY_PAGE = 50

export type AnomalyRecord = Anomaly & { sensors: Record<string, number> }

export type AnomalyRecordPage = { items: AnomalyRecord[]; next_cursor: string | null }

export type ModelVersion = {
  version: string
  aliases: string[]
  is_champion: boolean
  status: string
  created_at: string
  run_id: string | null
  family: string | null
  metrics: Record<string, number | null>
}

export type ModelPerformance = {
  model_name: string
  champion_version: string | null
  versions: ModelVersion[]
}

/** Newest first; `cursor` is the previous page's opaque `next_cursor`. */
export function fetchAnomalies(cursor?: string): Promise<AnomalyRecordPage> {
  const query = new URLSearchParams({ order: 'desc', limit: String(ANOMALY_PAGE) })
  if (cursor) query.set('cursor', cursor)
  return getJson<AnomalyRecordPage>(`/api/anomalies?${query.toString()}`)
}

export function fetchModelPerformance(): Promise<ModelPerformance> {
  return getJson<ModelPerformance>('/api/models/performance')
}

const NOT_CONFIGURED = 'model registry not configured; set MLFLOW_TRACKING_URI'

/** The API runs without MLflow: a state of its own, not an error. */
export function isRegistryNotConfigured(error: unknown): boolean {
  return error instanceof HttpError && error.status === 503 && error.message.endsWith(NOT_CONFIGURED)
}

/** A live `anomaly` event as a record: its `sensor_data` is the record's `sensors`. */
export function fromEvent(event: AnomalyEvent): AnomalyRecord {
  return {
    anomaly_id: event.anomaly_id,
    event_id: event.event_id,
    machine_id: event.machine_id,
    timestamp: event.timestamp,
    score: event.score,
    model_name: event.model_name,
    model_version: event.model_version,
    sensors: event.sensor_data,
  }
}

// The API's `desc` order: reading time, then anomaly_id. ISO UTC timestamps sort as strings.
function newerFirst(a: AnomalyRecord, b: AnomalyRecord): number {
  if (a.timestamp !== b.timestamp) return a.timestamp < b.timestamp ? 1 : -1
  if (a.anomaly_id === b.anomaly_id) return 0
  return a.anomaly_id < b.anomaly_id ? 1 : -1
}

/** Both lists in one, de-duplicated by `anomaly_id` (the incoming copy wins), newest first. */
export function mergeAnomalies(current: AnomalyRecord[], incoming: AnomalyRecord[]): AnomalyRecord[] {
  const ids = new Set(incoming.map((a) => a.anomaly_id))
  return [...incoming, ...current.filter((a) => !ids.has(a.anomaly_id))].sort(newerFirst)
}
