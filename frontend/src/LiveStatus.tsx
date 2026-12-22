// Live status of the one replayed compressor (feature 10, docs/api.md): fetches
// /api/machines/{id}/status on load, on every stream (re)connect and every 30 s, and applies
// the /api/stream `reading` deltas in between. Pub/sub is fire-and-forget, so the refetch on
// (re)connect is what keeps the view correct after missed deltas.
import { useCallback, useEffect, useState } from 'react'
import {
  applyDelta,
  type Delta,
  fetchStatus,
  type MachineStatus,
  RECONNECT_MS,
  REFRESH_MS,
} from './liveApi'

type Load =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; status: MachineStatus; refreshError: string | null }

type Connection = 'connecting' | 'live' | 'reconnecting'

const CONNECTION_TEXT: Record<Connection, string> = {
  connecting: 'Connecting to the live stream…',
  live: 'Live stream connected',
  reconnecting: 'Live stream lost; reconnecting…',
}

function formatValue(value: number): string {
  return Number.isInteger(value) ? String(value) : value.toFixed(3)
}

export default function LiveStatus() {
  const [load, setLoad] = useState<Load>({ kind: 'loading' })
  const [connection, setConnection] = useState<Connection>('connecting')

  // Promise callbacks, not `await`: the state is set when the fetch settles, never synchronously.
  const refresh = useCallback(
    () =>
      fetchStatus().then(
        (status) => setLoad({ kind: 'ready', status, refreshError: null }),
        (error: unknown) => {
          const message = error instanceof Error ? error.message : String(error)
          setLoad((current) =>
            current.kind === 'ready'
              ? { ...current, refreshError: message }
              : { kind: 'error', message },
          )
        },
      ),
    [],
  )

  useEffect(() => {
    let source: EventSource | null = null
    let retry: ReturnType<typeof setTimeout> | undefined
    let stopped = false

    const connect = () => {
      source = new EventSource('/api/stream')
      source.onopen = () => {
        setConnection('live')
        void refresh()
      }
      source.onerror = () => {
        setConnection('reconnecting')
        // The browser retries on its own unless the stream is CLOSED (e.g. an HTTP 503).
        if (source?.readyState === EventSource.CLOSED && !stopped) {
          source.close()
          retry = setTimeout(connect, RECONNECT_MS)
        }
      }
      source.addEventListener('reading', (event) => {
        let delta: Delta
        try {
          delta = JSON.parse((event as MessageEvent<string>).data) as Delta
        } catch {
          return
        }
        setLoad((current) =>
          current.kind === 'ready'
            ? { ...current, status: applyDelta(current.status, delta, new Date().toISOString()) }
            : current,
        )
      })
    }

    void refresh()
    connect()
    const timer = setInterval(() => void refresh(), REFRESH_MS)
    return () => {
      stopped = true
      clearInterval(timer)
      clearTimeout(retry)
      source?.close()
    }
  }, [refresh])

  return (
    <section aria-labelledby="live-title" className="live-status">
      <h2 id="live-title">
        Machine status <span className="badge">Live</span>
      </h2>
      <p className="note">
        Replay of the MetroPT-3 dataset (one metro train air compressor), not a live plant feed.
      </p>
      <p role="status" aria-live="polite" className={`connection ${connection}`}>
        {CONNECTION_TEXT[connection]}
      </p>

      {load.kind === 'loading' && <p>Loading status…</p>}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the machine status ({load.message}).</p>
          <button type="button" onClick={() => void refresh()}>
            Retry
          </button>
        </div>
      )}

      {load.kind === 'ready' && (
        <>
          {load.refreshError && (
            <p role="alert" className="error">
              Could not refresh the status ({load.refreshError}); showing the last known values.
            </p>
          )}
          <dl className="facts">
            <dt>Machine</dt>
            <dd>{load.status.machine_id}</dd>
            <dt>Status</dt>
            <dd className={load.status.status}>{load.status.status}</dd>
            <dt>Total events</dt>
            <dd>{load.status.total_events.toLocaleString('en-US')}</dd>
            <dt>Last update (UTC)</dt>
            <dd>{load.status.last_update ?? '—'}</dd>
            <dt>Reading time (UTC)</dt>
            <dd>{load.status.latest_reading?.timestamp ?? '—'}</dd>
          </dl>
          {load.status.latest_reading ? (
            <table>
              <caption>Latest sensor values</caption>
              <thead>
                <tr>
                  <th scope="col">Sensor</th>
                  <th scope="col">Value</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(load.status.latest_reading.sensors).map(([name, value]) => (
                  <tr key={name}>
                    <th scope="row">{name}</th>
                    <td>{formatValue(value)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <p>No readings yet. Start the producer and the processor to replay the dataset.</p>
          )}
        </>
      )}
    </section>
  )
}
