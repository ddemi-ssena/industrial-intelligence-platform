// Data and logic for the live status view (docs/api.md): the API shapes, the status fetch and
// how a /api/stream delta updates a status.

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

export async function fetchStatus(): Promise<MachineStatus> {
  const response = await fetch(`/api/machines/${MACHINE_ID}/status`)
  if (!response.ok) {
    let detail = response.statusText
    try {
      const body: unknown = await response.json()
      if (body && typeof body === 'object' && 'detail' in body) detail = String(body.detail)
    } catch {
      // not JSON; keep the status text
    }
    throw new Error(`HTTP ${response.status}${detail ? `: ${detail}` : ''}`)
  }
  return (await response.json()) as MachineStatus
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
