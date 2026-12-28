// Anomalies per day from the marts (`/api/analytics/trends`), failure-window days hatched.
// Fetched once: marts change only when the ELT chain runs, never on a stream event.
import { useCallback, useEffect, useState } from 'react'
import { BarChart } from './charts'
import { errorMessage, MACHINE_ID } from './liveApi'
import { fetchTrends, isNotBuilt, type Trends } from './overviewApi'

type Load =
  | { kind: 'loading' }
  | { kind: 'not-built' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; trends: Trends }

export default function AnomalyTrends() {
  const [load, setLoad] = useState<Load>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetchTrends(MACHINE_ID).then(
        (trends) => setLoad({ kind: 'ready', trends }),
        (error: unknown) =>
          setLoad(
            isNotBuilt(error) ? { kind: 'not-built' } : { kind: 'error', message: errorMessage(error) },
          ),
      ),
    [],
  )

  useEffect(() => {
    void refresh()
  }, [refresh])

  return (
    <section aria-labelledby="anomaly-trends-title" className="wide">
      <h2 id="anomaly-trends-title">
        Anomaly trends <span className="badge historical">Historical</span>
      </h2>

      {load.kind === 'loading' && <p>Loading anomaly trends…</p>}

      {load.kind === 'not-built' && (
        <p className="note">
          The daily analytics are not built yet. Run the ELT chain (<code>iip_elt</code> in
          Airflow) to build the marts.
        </p>
      )}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the anomaly trends ({load.message}).</p>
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
          <p className="note">Marts updated {load.trends.updated_at} (UTC)</p>
          {load.trends.items.length === 0 ? (
            <p>No daily data yet.</p>
          ) : (
            <BarChart
              title="Anomalies per day"
              unit="anomalies"
              valueLabel="Anomalies on a day"
              markedLabel="Day overlaps a documented failure"
              days={load.trends.items.map((d) => ({
                date: d.date,
                value: d.anomaly_count,
                marked: d.in_failure_window,
              }))}
            />
          )}
        </>
      )}
    </section>
  )
}
