// The anomaly list: the scorer's records newest first, 50 at a time, with live `anomaly` events
// merged in. Presentational: the page owns the data, the stream and the selected anomaly.
import type { AnomalyRecord } from './anomalyApi'
import type { Machine } from './overviewApi'

export type ListLoad =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | {
      kind: 'ready'
      items: AnomalyRecord[]
      next: string | null
      loadingMore: boolean
      moreError: string | null
      refreshError: string | null
    }

type Props = {
  load: ListLoad
  machines: Record<string, Machine>
  championVersion: string | null
  selected: string | null
  onRetry: () => void
  onLoadOlder: (cursor: string) => void
  onSelect: (anomalyId: string | null) => void
}

export const DETAILS_ID = 'anomaly-details'

export default function AnomalyList(props: Props) {
  const { load, machines, championVersion, selected, onRetry, onLoadOlder, onSelect } = props
  return (
    <section aria-labelledby="anomaly-list-title" className="wide">
      <h2 id="anomaly-list-title">
        Anomalies <span className="badge">Live</span>
      </h2>

      {load.kind === 'loading' && <p>Loading anomalies…</p>}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the anomalies ({load.message}).</p>
          <button type="button" onClick={onRetry}>
            Retry
          </button>
        </div>
      )}

      {load.kind === 'ready' && (
        <>
          {load.refreshError && (
            <p role="alert" className="error">
              Could not refresh the anomalies ({load.refreshError}); showing the last known list.
            </p>
          )}
          {load.items.length === 0 ? (
            <p>
              No anomalies recorded yet. Run the scorer (<code>iip-scorer</code>) while the dataset
              is replayed.
            </p>
          ) : (
            <>
              <p className="note">{load.items.length.toLocaleString('en-US')} anomalies shown</p>
              <div className="scroll-x">
                <table>
                  <caption>Anomalies, newest first</caption>
                  <thead>
                    <tr>
                      <th scope="col">Reading time (UTC)</th>
                      <th scope="col">Machine</th>
                      <th scope="col">Score</th>
                      <th scope="col">Model</th>
                      <th scope="col">Sensors</th>
                    </tr>
                  </thead>
                  <tbody>
                    {load.items.map((a) => {
                      const machine = machines[a.machine_id]
                      const open = selected === a.anomaly_id
                      return (
                        <tr key={a.anomaly_id}>
                          <th scope="row">{a.timestamp}</th>
                          <td>
                            {machine?.name ?? a.machine_id}
                            {machine?.simulated && (
                              <span className="badge historical">Simulated</span>
                            )}
                          </td>
                          <td>{a.score.toFixed(3)}</td>
                          <td>
                            {a.model_name} v{a.model_version}
                            {a.model_version === championVersion && ' (champion)'}
                          </td>
                          <td>
                            <button
                              type="button"
                              aria-expanded={open}
                              aria-controls={open ? DETAILS_ID : undefined}
                              aria-label={`${open ? 'Hide' : 'Show'} sensors of ${a.timestamp}`}
                              onClick={() => onSelect(open ? null : a.anomaly_id)}
                            >
                              {open ? 'Hide sensors' : 'Show sensors'}
                            </button>
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            </>
          )}
          {load.moreError && (
            <div role="alert" className="error">
              <p>Could not load older anomalies ({load.moreError}).</p>
              {load.next && (
                <button type="button" onClick={() => onLoadOlder(load.next as string)}>
                  Retry
                </button>
              )}
            </div>
          )}
          {load.next && !load.moreError && (
            <button
              type="button"
              disabled={load.loadingMore}
              onClick={() => onLoadOlder(load.next as string)}
            >
              {load.loadingMore ? 'Loading older anomalies…' : 'Load older anomalies'}
            </button>
          )}
        </>
      )}
    </section>
  )
}
