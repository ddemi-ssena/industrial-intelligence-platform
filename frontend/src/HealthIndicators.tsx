// Health indicators of one machine: separate, sourced facts, with no combined health level (the
// levels are undefined; see the project overview). Live: the heartbeat and the anomaly count.
// Historical: documented failure windows and data gaps from the marts, fetched once.
import { useCallback, useEffect, useState } from 'react'
import { errorMessage } from './liveApi'
import { failureSummary, latestGap } from './machineApi'
import { fetchTrends, isNotBuilt, type Trends } from './overviewApi'
import type { StatusLoad } from './useMachineStatus'

type MartsLoad =
  | { kind: 'loading' }
  | { kind: 'not-built' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; trends: Trends }

type Props = {
  machineId: string
  status: StatusLoad
  /** The anomaly count, never below what live events have already shown. */
  anomalies: number | null
}

const count = (n: number) => n.toLocaleString('en-US')

export default function HealthIndicators({ machineId, status, anomalies }: Props) {
  const [marts, setMarts] = useState<MartsLoad>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetchTrends(machineId).then(
        (trends) => setMarts({ kind: 'ready', trends }),
        (error: unknown) =>
          setMarts(
            isNotBuilt(error) ? { kind: 'not-built' } : { kind: 'error', message: errorMessage(error) },
          ),
      ),
    [machineId],
  )

  useEffect(() => {
    void refresh()
  }, [refresh])

  const failures = marts.kind === 'ready' ? failureSummary(marts.trends.items) : null
  const gap = marts.kind === 'ready' ? latestGap(marts.trends.items) : null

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
      {marts.kind === 'loading' && <p>Loading historical indicators…</p>}
      {marts.kind === 'not-built' && (
        <p className="note">
          The daily analytics are not built yet. Run the ELT chain (<code>iip_elt</code> in
          Airflow) to build the marts.
        </p>
      )}
      {marts.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the historical indicators ({marts.message}).</p>
          <button
            type="button"
            onClick={() => {
              setMarts({ kind: 'loading' })
              void refresh()
            }}
          >
            Retry
          </button>
        </div>
      )}
      {marts.kind === 'ready' &&
        (marts.trends.items.length === 0 ? (
          <p>No daily data yet.</p>
        ) : (
          <>
            <p className="note">Marts updated {marts.trends.updated_at} (UTC)</p>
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
