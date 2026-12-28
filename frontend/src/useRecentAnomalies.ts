// The latest anomalies for the Overview: fetched on load and on every stream (re)connect, with
// each `anomaly` event prepended (de-duplicated by `anomaly_id`, capped at RECENT_LIMIT).
import { useCallback, useState } from 'react'
import { type AnomalyEvent, errorMessage } from './liveApi'
import { type Anomaly, fetchRecentAnomalies } from './overviewApi'

export const RECENT_LIMIT = 10

export type RecentLoad =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; items: Anomaly[]; refreshError: string | null }

export function prepend(items: Anomaly[], anomaly: Anomaly, limit = RECENT_LIMIT): Anomaly[] {
  return [anomaly, ...items.filter((a) => a.anomaly_id !== anomaly.anomaly_id)].slice(0, limit)
}

export function useRecentAnomalies() {
  const [load, setLoad] = useState<RecentLoad>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetchRecentAnomalies(RECENT_LIMIT).then(
        (page) => setLoad({ kind: 'ready', items: page.items, refreshError: null }),
        (error: unknown) => {
          const message = errorMessage(error)
          setLoad((current) =>
            current.kind === 'ready'
              ? { ...current, refreshError: message }
              : { kind: 'error', message },
          )
        },
      ),
    [],
  )

  const onAnomaly = useCallback((event: AnomalyEvent) => {
    const anomaly: Anomaly = {
      anomaly_id: event.anomaly_id,
      event_id: event.event_id,
      machine_id: event.machine_id,
      timestamp: event.timestamp,
      score: event.score,
      model_name: event.model_name,
      model_version: event.model_version,
    }
    setLoad((current) =>
      current.kind === 'ready' ? { ...current, items: prepend(current.items, anomaly) } : current,
    )
  }, [])

  return { load, refresh, onAnomaly }
}
