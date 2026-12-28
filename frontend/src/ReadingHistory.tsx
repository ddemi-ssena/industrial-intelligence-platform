// The machine's stored readings (`GET /api/machines/{id}/readings`), newest first, 50 at a time.
// Historical: stream events never add rows; "Refresh" refetches the first page.
import { useCallback, useEffect, useState } from 'react'
import { errorMessage, formatValue, type Reading } from './liveApi'
import { fetchReadings } from './machineApi'

type Load =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | {
      kind: 'ready'
      items: Reading[]
      next: string | null
      loadingMore: boolean
      moreError: string | null
    }

type Props = {
  machineId: string
  /** The machine's sensor names in schema order; until known, the first reading's keys. */
  sensors: string[] | null
}

export default function ReadingHistory({ machineId, sensors }: Props) {
  const [load, setLoad] = useState<Load>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetchReadings(machineId).then(
        (page) =>
          setLoad({
            kind: 'ready',
            items: page.items,
            next: page.next_cursor,
            loadingMore: false,
            moreError: null,
          }),
        (error: unknown) => setLoad({ kind: 'error', message: errorMessage(error) }),
      ),
    [machineId],
  )

  useEffect(() => {
    void refresh()
  }, [refresh])

  function loadOlder(cursor: string) {
    setLoad((current) =>
      current.kind === 'ready' ? { ...current, loadingMore: true, moreError: null } : current,
    )
    void fetchReadings(machineId, cursor).then(
      (page) =>
        setLoad((current) =>
          current.kind === 'ready'
            ? {
                ...current,
                items: [...current.items, ...page.items],
                next: page.next_cursor,
                loadingMore: false,
              }
            : current,
        ),
      (error: unknown) =>
        setLoad((current) =>
          current.kind === 'ready'
            ? { ...current, loadingMore: false, moreError: errorMessage(error) }
            : current,
        ),
    )
  }

  const columns = sensors ?? (load.kind === 'ready' ? Object.keys(load.items[0]?.sensors ?? {}) : [])

  return (
    <section aria-labelledby="history-title" className="wide">
      <h2 id="history-title">
        Reading history <span className="badge historical">Historical</span>
      </h2>

      {load.kind === 'loading' && <p>Loading readings…</p>}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the readings ({load.message}).</p>
          <button
            type="button"
            onClick={() => {
              setLoad({ kind: 'loading' })
              void refresh()
            }}
          >
            Retry
          </button>
        </div>
      )}

      {load.kind === 'ready' && (
        <>
          <button type="button" onClick={() => void refresh()}>
            Refresh
          </button>
          {load.items.length === 0 ? (
            <p>No readings yet. Start the producer and the processor to replay the dataset.</p>
          ) : (
            <div className="scroll-x">
              <table>
                <caption>Stored readings, newest first</caption>
                <thead>
                  <tr>
                    <th scope="col">Reading time (UTC)</th>
                    {columns.map((name) => (
                      <th scope="col" key={name}>
                        {name}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {load.items.map((r) => (
                    <tr key={r.event_id}>
                      <th scope="row">{r.timestamp}</th>
                      {columns.map((name) => (
                        <td key={name}>
                          {r.sensors[name] === undefined ? '—' : formatValue(r.sensors[name])}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {load.moreError && (
            <div role="alert" className="error">
              <p>Could not load older readings ({load.moreError}).</p>
              {load.next && (
                <button type="button" onClick={() => loadOlder(load.next as string)}>
                  Retry
                </button>
              )}
            </div>
          )}
          {load.next && !load.moreError && (
            <button
              type="button"
              disabled={load.loadingMore}
              onClick={() => loadOlder(load.next as string)}
            >
              {load.loadingMore ? 'Loading older readings…' : 'Load older readings'}
            </button>
          )}
        </>
      )}
    </section>
  )
}
