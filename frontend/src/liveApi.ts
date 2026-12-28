// Data and logic for the live machine status (docs/api.md): the API shapes, the JSON fetch,
// how a /api/stream delta updates a status, and the guard that keeps a late fetch from moving
// the view backwards.

export const MACHINE_ID = 'METROPT_COMPRESSOR_01'
export const REFRESH_MS = 30_000
export const RECONNECT_MS = 5_000

export type Reading = {
  event_id: string
  timestamp: string
  processing_version: string
  sensors: Record<string, number>
}

export type MachineStatus = {
  machine_id: string
  status: 'online' | 'offline'
  total_events: number
  anomaly_count: number
  last_update: string | null
  latest_reading: Reading | null
}

export type Delta = {
  total_events: number
  newer: boolean
  event_id: string
  machine_id: string
  timestamp: string
  sensors: Record<string, number>
}

/** The scorer's message on `live:events`, relayed as an SSE `anomaly` event (docs/redis.md). */
export type AnomalyEvent = {
  anomaly_count: number
  anomaly_id: string
  event_id: string
  machine_id: string
  timestamp: string
  score: number
  model_name: string
  model_version: string
  sensor_data: Record<string, number>
}

export class HttpError extends Error {
  readonly status: number
  readonly body: unknown

  constructor(status: number, detail: string, body: unknown) {
    super(`HTTP ${status}${detail ? `: ${detail}` : ''}`)
    this.status = status
    this.body = body
  }
}

/** GET `url` as JSON; a non-2xx answer throws an `HttpError` carrying the API's `detail`. */
export async function getJson<T>(url: string): Promise<T> {
  const response = await fetch(url)
  if (!response.ok) {
    let detail = response.statusText
    let body: unknown = null
    try {
      body = await response.json()
      if (body && typeof body === 'object' && 'detail' in body) detail = String(body.detail)
    } catch {
      // not JSON; keep the status text
    }
    throw new HttpError(response.status, detail, body)
  }
  return (await response.json()) as T
}

/** A sensor value: digital ones and whole numbers as they are, analog ones to 3 decimals. */
export function formatValue(value: number): string {
  return Number.isInteger(value) ? String(value) : value.toFixed(3)
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

export function fetchStatus(machineId = MACHINE_ID): Promise<MachineStatus> {
  return getJson<MachineStatus>(`/api/machines/${encodeURIComponent(machineId)}/status`)
}

export function applyDelta(status: MachineStatus, delta: Delta, now: string): MachineStatus {
  if (delta.machine_id !== status.machine_id) return status
  return {
    ...status,
    status: 'online',
    total_events: delta.total_events,
    last_update: now, // the server's value arrives with the next refetch
    latest_reading: delta.newer
      ? {
          event_id: delta.event_id,
          timestamp: delta.timestamp,
          processing_version: status.latest_reading?.processing_version ?? '',
          sensors: delta.sensors,
        }
      : status.latest_reading,
  }
}

/**
 * A fetched status, unless deltas applied while the fetch was in flight are newer (F-19): the
 * counter only grows within one state version, so a higher current `total_events` means the
 * fetch read Redis before them. A rebuild that lowers the counter shows with the next delta.
 */
export function mergeFetched(current: MachineStatus | null, fetched: MachineStatus): MachineStatus {
  if (!current || current.total_events <= fetched.total_events) return fetched
  return { ...fetched, total_events: current.total_events, latest_reading: current.latest_reading }
}
