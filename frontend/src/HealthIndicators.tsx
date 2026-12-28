// Health indicators of one machine: separate, sourced facts, with no combined health level (the
// levels are undefined; see the project overview). Live: the heartbeat and the anomaly count.
// Historical: documented failure windows and data gaps from the marts, fetched once.
import { useCallback } from 'react'
import { failureSummary, latestGap } from './machineApi'
import MartsState from './MartsState'
import { fetchTrends } from './overviewApi'
import type { StatusLoad } from './useMachineStatus'
import { useMarts } from './useMarts'

type Props = {
  machineId: string
  status: StatusLoad
  /** The anomaly count, never below what live events have already shown. */
  anomalies: number | null
}

const count = (n: number) => n.toLocaleString('en-US')

export default function HealthIndicators({ machineId, status, anomalies }: Props) {
  const { load: marts, retry } = useMarts(
    useCallback(() => fetchTrends(machineId), [machineId]),
  )

  const failures = marts.kind === 'ready' ? failureSummary(marts.data.items) : null
  const gap = marts.kind === 'ready' ? latestGap(marts.data.items) : null

  return (
    <section aria-labelledby="health-title">
      <h2 id="health-title">Health indicators</h2>
      <p className="note">Separate facts, each with its source; no combined health level.</p>

      <h3>
        Live <span className="badge">Live</span>
      </h3>
      {status.kind === 'loading' && <p>Loading live indicators…</p>}
      {status.kind === 'error' && (
        <p className="error">Live indicators unavailable ({status.message}).</p>
      )}
      {status.kind === 'ready' && (
        <dl className="facts">
          <dt>Heartbeat</dt>
          <dd>
            <span className={status.status.status}>{status.status.status}</span>{' '}
            {status.status.status === 'online'
              ? '(a reading arrived in the last 60 s)'
              : '(no reading in the last 60 s)'}
          </dd>
          <dt>Anomalies detected</dt>
          <dd>{count(anomalies ?? status.status.anomaly_count)}</dd>
        </dl>
      )}

      <h3>
        Historical <span className="badge historical">Historical</span>
      </h3>
      <MartsState load={marts} what="historical indicators" onRetry={retry} />
      {marts.kind === 'ready' &&
        (marts.data.items.length === 0 ? (
          <p>No daily data yet.</p>
        ) : (
          <>
            <p className="note">Marts updated {marts.data.updated_at} (UTC)</p>
            <dl className="facts">
              <dt>Documented failure windows</dt>
              <dd>
                {failures && failures.count > 0
                  ? `${count(failures.count)} ${failures.count === 1 ? 'day overlaps' : 'days overlap'} one; latest ${failures.latest}`
                  : 'no documented failure window'}
              </dd>
              <dt>Longest data gap</dt>
              <dd>{gap ? `${count(gap.seconds)} s on ${gap.date}` : '—'}</dd>
            </dl>
          </>
        ))}
    </section>
  )
}
