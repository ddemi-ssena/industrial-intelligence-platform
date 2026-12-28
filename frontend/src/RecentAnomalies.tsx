// The most recent anomalies the scorer stored (`/api/anomalies`), newest first, with live
// `anomaly` events added at the top.
import type { Machine } from './overviewApi'
import type { RecentLoad } from './useRecentAnomalies'

type Props = {
  load: RecentLoad
  machines: Record<string, Machine>
  onRetry: () => void
}

export default function RecentAnomalies({ load, machines, onRetry }: Props) {
  return (
    <section aria-labelledby="recent-title" className="recent wide">
      <h2 id="recent-title">
        Recent anomalies <span className="badge">Live</span>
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
            <p>No anomalies recorded yet.</p>
          ) : (
            <table>
              <caption>The latest {load.items.length} anomalies, newest first</caption>
              <thead>
                <tr>
                  <th scope="col">Reading time (UTC)</th>
                  <th scope="col">Machine</th>
                  <th scope="col">Score</th>
                  <th scope="col">Model</th>
                </tr>
              </thead>
              <tbody>
                {load.items.map((a) => (
                  <tr key={a.anomaly_id}>
                    <td>{a.timestamp}</td>
                    <td>{machines[a.machine_id]?.name ?? a.machine_id}</td>
                    <td>{a.score.toFixed(3)}</td>
                    <td>
                      {a.model_name} v{a.model_version}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </>
      )}
    </section>
  )
}
