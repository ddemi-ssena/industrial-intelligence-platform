// Daily trends from the marts (`/api/analytics/trends`): oil temperature, reservoir pressure and
// anomaly counts. Fetched once; marts change only when the ELT chain runs, never on a stream event.
import { useCallback, useEffect, useState } from 'react'
import { BarChart, LineChart } from './charts'
import { errorMessage, HttpError, MACHINE_ID } from './liveApi'
import { fetchTrends, type Trends as TrendsBody } from './overviewApi'

type Load =
  | { kind: 'loading' }
  | { kind: 'not-built' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; trends: TrendsBody }

const NOT_BUILT = 'analytics not built; run the ELT chain'

export default function Trends({ machineId = MACHINE_ID }: { machineId?: string }) {
  const [load, setLoad] = useState<Load>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetchTrends(machineId).then(
        (trends) => setLoad({ kind: 'ready', trends }),
        (error: unknown) => {
          const notBuilt =
            error instanceof HttpError && error.status === 503 && error.message.endsWith(NOT_BUILT)
          setLoad(notBuilt ? { kind: 'not-built' } : { kind: 'error', message: errorMessage(error) })
        },
      ),
    [machineId],
  )

  useEffect(() => {
    void refresh()
  }, [refresh])

  return (
    <section aria-labelledby="trends-title" className="trends wide">
      <h2 id="trends-title">
        Daily trends <span className="badge historical">Historical</span>
      </h2>

      {load.kind === 'loading' && <p>Loading trends…</p>}

      {load.kind === 'not-built' && (
        <p className="note">
          The daily analytics are not built yet. Run the ELT chain (<code>iip_elt</code> in
          Airflow) to build the marts.
        </p>
      )}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the trends ({load.message}).</p>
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
            <div className="charts">
              <LineChart
                title="Oil temperature (daily average)"
                unit="°C"
                digits={1}
                series={1}
                points={load.trends.items.map((d) => ({ date: d.date, value: d.avg_oil_temperature }))}
              />
              <LineChart
                title="Reservoir pressure (daily average)"
                unit="bar"
                digits={2}
                series={2}
                points={load.trends.items.map((d) => ({ date: d.date, value: d.avg_reservoirs }))}
              />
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
            </div>
          )}
        </>
      )}
    </section>
  )
}
