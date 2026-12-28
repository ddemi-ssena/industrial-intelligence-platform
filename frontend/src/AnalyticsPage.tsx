// The Analytics and Reports page at `/analytics` (feature 25b): the stored history from the marts
// and the model registry. No live stream: everything here changes only with an ELT run or a
// training run. One trends request feeds the daily metrics, the comparison and the anomaly chart.
import { useEffect, useState } from 'react'
import { fetchSensorStats } from './analyticsApi'
import { BarChart } from './charts'
import DailyMetrics from './DailyMetrics'
import FailureComparison from './FailureComparison'
import { MACHINE_ID } from './liveApi'
import ModelInfo from './ModelInfo'
import { fetchMachines, fetchTrends, type Machine } from './overviewApi'
import SensorStats from './SensorStats'
import { useMarts } from './useMarts'
import { useModelPerformance } from './useModelPerformance'

const loadTrends = () => fetchTrends(MACHINE_ID)
const loadStats = () => fetchSensorStats(MACHINE_ID)

export default function AnalyticsPage() {
  const trends = useMarts(loadTrends)
  const stats = useMarts(loadStats)
  const model = useModelPerformance()
  const [machine, setMachine] = useState<Machine | undefined>(undefined)

  useEffect(() => {
    void fetchMachines().then(
      (items) => setMachine(items.find((m) => m.machine_id === MACHINE_ID)),
      () => {}, // the name is optional; the page shows the id
    )
  }, [])

  const days = trends.load.kind === 'ready' ? trends.load.data.items : []

  return (
    <div className="machine-page">
      <p>
        {machine?.name ?? MACHINE_ID}
        {machine?.simulated && <span className="badge historical">Simulated</span>}
        <span className="note"> — stored history as of the last ELT run, not live values.</span>
      </p>
      <DailyMetrics load={trends.load} onRetry={trends.retry} />
      {days.length > 0 && (
        <>
          <FailureComparison days={days} />
          <section aria-labelledby="analytics-anomalies-title">
            <h2 id="analytics-anomalies-title">
              Anomaly trends <span className="badge historical">Historical</span>
            </h2>
            <BarChart
              title="Anomalies per day"
              unit="anomalies"
              valueLabel="Anomalies on a day"
              markedLabel="Day overlaps a documented failure"
              days={days.map((d) => ({
                date: d.date,
                value: d.anomaly_count,
                marked: d.in_failure_window,
              }))}
            />
          </section>
        </>
      )}
      <SensorStats load={stats.load} onRetry={stats.retry} />
      <ModelInfo load={model.load} onRetry={model.retry} />
    </div>
  )
}
