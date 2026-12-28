// The live status of one machine: fetched on demand (the page calls `refresh` on load, on
// every stream (re)connect and every 30 s) and updated by `reading` deltas in between.
import { useCallback, useState } from 'react'
import {
  applyDelta,
  type Delta,
  errorMessage,
  fetchStatus,
  MACHINE_ID,
  type MachineStatus,
  mergeFetched,
} from './liveApi'

export type StatusLoad =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; status: MachineStatus; refreshError: string | null }

export function useMachineStatus(machineId = MACHINE_ID) {
  const [load, setLoad] = useState<StatusLoad>({ kind: 'loading' })

  // Promise callbacks, not `await`: the state is set when the fetch settles, never synchronously.
  const refresh = useCallback(
    () =>
      fetchStatus(machineId).then(
        (status) =>
          setLoad((current) => ({
            kind: 'ready',
            status: mergeFetched(current.kind === 'ready' ? current.status : null, status),
            refreshError: null,
          })),
        (error: unknown) => {
          const message = errorMessage(error)
          setLoad((current) =>
            current.kind === 'ready'
              ? { ...current, refreshError: message }
              : { kind: 'error', message },
          )
        },
      ),
    [machineId],
  )

  const onReading = useCallback((delta: Delta) => {
    setLoad((current) =>
      current.kind === 'ready'
        ? { ...current, status: applyDelta(current.status, delta, new Date().toISOString()) }
        : current,
    )
  }, [])

  return { load, refresh, onReading }
}
