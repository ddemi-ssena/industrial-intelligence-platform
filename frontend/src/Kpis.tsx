// The Overview's key figures: live counters from Redis and historical totals from the marts,
// each part with its own error (docs/api.md, /api/dashboard/summary).
import { Link } from 'react-router'
import type { Machine } from './overviewApi'
import type { SummaryLoad } from './useSummary'

type Props = {
  load: SummaryLoad
  machines: Record<string, Machine>
  onRetry: () => void
}

const count = (n: number) => n.toLocaleString('en-US')

export default function Kpis({ load, machines, onRetry }: Props) {
  return (
    <section aria-labelledby="kpis-title" className="kpis">
      <h2 id="kpis-title">Key figures</h2>

      {load.kind === 'loading' && <p>Loading key figures…</p>}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the key figures ({load.message}).</p>
          <button type="button" onClick={onRetry}>
            Retry
          </button>
        </div>
      )}

      {load.kind === 'ready' && (
        <>
          {load.refreshError && (
            <p role="alert" className="error">
              Could not refresh the key figures ({load.refreshError}); showing the last known
              values.
            </p>
          )}
          <div className="kpi-groups">
            <div aria-labelledby="kpis-live-title">
              <h3 id="kpis-live-title">
                Live <span className="badge">Live</span>
              </h3>
              {load.summary.live ? (
                <dl className="facts">
                  <dt>Total readings</dt>
                  <dd>{count(load.summary.live.total_events)}</dd>
                  <dt>Total anomalies</dt>
                  <dd>{count(load.summary.live.anomaly_count)}</dd>
                  <dt>Last update (UTC)</dt>
                  <dd>{load.summary.live.last_update ?? '—'}</dd>
                  <dt>Current status</dt>
                  <dd>
                    <ul className="machines">
                      {load.summary.live.machines.map((m) => {
                        const known = machines[m.machine_id]
                        return (
                          <li key={m.machine_id}>
                            <Link to={`/machines/${encodeURIComponent(m.machine_id)}`}>
                              {known?.name ?? m.machine_id}
                            </Link>
                            :{' '}
                            <span className={m.status}>{m.status}</span>
                            {known?.simulated && <span className="badge historical">Simulated</span>}
                          </li>
                        )
                      })}
                    </ul>
                  </dd>
                </dl>
              ) : (
                <p className="error">Live figures unavailable ({load.summary.errors.live}).</p>
              )}
            </div>

            <div aria-labelledby="kpis-history-title">
              <h3 id="kpis-history-title">
                Historical <span className="badge historical">Historical</span>
              </h3>
              {load.summary.history ? (
                <>
                  <p className="note">Marts updated {load.summary.history.updated_at} (UTC)</p>
                  <dl className="facts">
                    <dt>Readings</dt>
                    <dd>{count(load.summary.history.reading_count)}</dd>
                    <dt>Anomalies</dt>
                    <dd>{count(load.summary.history.anomaly_count)}</dd>
                    <dt>Documented failures</dt>
                    <dd>{count(load.summary.history.failure_event_count)}</dd>
                    <dt>Days with data</dt>
                    <dd>{count(load.summary.history.day_count)}</dd>
                    <dt>Reading range (UTC)</dt>
                    <dd>
                      {load.summary.history.first_reading
                        ? `${load.summary.history.first_reading} – ${load.summary.history.last_reading}`
                        : '—'}
                    </dd>
                  </dl>
                </>
              ) : (
                <p className="error">
                  Historical figures unavailable ({load.summary.errors.history}).
                </p>
              )}
            </div>
          </div>
        </>
      )}
    </section>
  )
}
