// Daily trends from the marts (`/api/analytics/trends`): oil temperature, reservoir pressure and
// anomaly counts. Fetched once; marts change only when the ELT chain runs, never on a stream event.
import { useCallback } from 'react'
import { BarChart, LineChart } from './charts'
import { MACHINE_ID } from './liveApi'
import MartsState from './MartsState'
import { fetchTrends } from './overviewApi'
import { useMarts } from './useMarts'

export default function Trends({ machineId = MACHINE_ID }: { machineId?: string }) {
  const { load, retry } = useMarts(
    useCallback(() => fetchTrends(machineId), [machineId]),
  )

  return (
    <section aria-labelledby="trends-title" className="trends wide">
      <h2 id="trends-title">
        Daily trends <span className="badge historical">Historical</span>
      </h2>

      <MartsState load={load} what="trends" onRetry={retry} />

      {load.kind === 'ready' && (
        <>
          <p className="note">Marts updated {load.data.updated_at} (UTC)</p>
          {load.data.items.length === 0 ? (
            <p>No daily data yet.</p>
          ) : (
            <div className="charts">
              <LineChart
                title="Oil temperature (daily average)"
                unit="°C"
                digits={1}
                series={1}
                points={load.data.items.map((d) => ({ date: d.date, value: d.avg_oil_temperature }))}
              />
              <LineChart
                title="Reservoir pressure (daily average)"
                unit="bar"
                digits={2}
                series={2}
                points={load.data.items.map((d) => ({ date: d.date, value: d.avg_reservoirs }))}
              />
              <BarChart
                title="Anomalies per day"
                unit="anomalies"
                valueLabel="Anomalies on a day"
                markedLabel="Day overlaps a documented failure"
                days={load.data.items.map((d) => ({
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
