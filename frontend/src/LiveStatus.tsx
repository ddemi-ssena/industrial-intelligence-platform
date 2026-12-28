// The latest sensor values of one machine (feature 10, docs/api.md). Presentational: the page
// owns the data (`useMachineStatus`) and the one stream that updates it.
import { formatValue } from './liveApi'
import { compressorState } from './machineApi'
import type { StatusLoad } from './useMachineStatus'

type Props = {
  load: StatusLoad
  onRetry: () => void
  /** Adds the compressor state from the latest `COMP` (the Machine Monitoring page). */
  showCompressor?: boolean
}

export default function LiveStatus({ load, onRetry, showCompressor = false }: Props) {
  return (
    <section aria-labelledby="live-title" className="live-status">
      <h2 id="live-title">
        Machine status <span className="badge">Live</span>
      </h2>

      {load.kind === 'loading' && <p>Loading status…</p>}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the machine status ({load.message}).</p>
          <button type="button" onClick={onRetry}>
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
            {showCompressor && load.status.latest_reading && (
              <>
                <dt>Compressor</dt>
                <dd>
                  {compressorState(load.status.latest_reading.sensors) ?? 'Unknown'} (COMP ={' '}
                  {load.status.latest_reading.sensors.COMP ?? '—'})
                </dd>
              </>
            )}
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
