// The dashboard summary and machine names for the KPIs: refetched by the page, moved forward by
// `reading` deltas (total, status) and `anomaly` events (+1 each: the scorer publishes once per
// dashboard increment, docs/redis.md).
import { useCallback, useState } from 'react'
import { type Delta, errorMessage } from './liveApi'
import { fetchMachines, fetchSummary, type Machine, mergeSummary, type Summary } from './overviewApi'

export type SummaryLoad =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; summary: Summary; refreshError: string | null }

function bothMissing(summary: Summary): string | null {
  if (summary.live || summary.history) return null
  return [summary.errors.live, summary.errors.history].filter(Boolean).join('; ') || 'no data'
}

export function useSummary() {
  const [load, setLoad] = useState<SummaryLoad>({ kind: 'loading' })
  const [machines, setMachines] = useState<Record<string, Machine>>({})

  const fail = useCallback((message: string) => {
    setLoad((current) =>
      current.kind === 'ready' ? { ...current, refreshError: message } : { kind: 'error', message },
    )
  }, [])

  const refresh = useCallback(
    () =>
      fetchSummary().then(
        (summary) => {
          const missing = bothMissing(summary)
          if (missing) {
            fail(missing)
            return
          }
          setLoad((current) => ({
            kind: 'ready',
            summary: mergeSummary(current.kind === 'ready' ? current.summary : null, summary),
            refreshError: null,
          }))
        },
        (error: unknown) => fail(errorMessage(error)),
      ),
    [fail],
  )

  // Names and the simulated flag only; without them the KPIs show the ids.
  const loadMachines = useCallback(
    () =>
      fetchMachines().then(
        (items) => setMachines(Object.fromEntries(items.map((m) => [m.machine_id, m]))),
        () => {},
      ),
    [],
  )

  const updateLive = useCallback((change: (live: NonNullable<Summary['live']>) => Summary['live']) => {
    setLoad((current) =>
      current.kind === 'ready' && current.summary.live
        ? { ...current, summary: { ...current.summary, live: change(current.summary.live) } }
        : current,
    )
  }, [])

  const onReading = useCallback(
    (delta: Delta) =>
      updateLive((live) => ({
        ...live,
        total_events: delta.total_events,
        last_update: new Date().toISOString(), // the server's value arrives with the next refetch
        machines: live.machines.map((m) =>
          m.machine_id === delta.machine_id ? { ...m, status: 'online' } : m,
        ),
      })),
    [updateLive],
  )

  const onAnomaly = useCallback(
    // Every event is one dashboard increment; its own `anomaly_count` is the machine's.
    () =>
      updateLive((live) => ({ ...live, anomaly_count: live.anomaly_count + 1 })),
    [updateLive],
  )

  return { load, machines, refresh, loadMachines, onReading, onAnomaly }
}
