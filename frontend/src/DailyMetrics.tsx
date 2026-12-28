// The daily rows of the marts: a line chart per measure and every day in one table, newest first.
import { LineChart } from './charts'
import { formatNumber } from './chartScale'
import MartsState from './MartsState'
import type { Trends } from './overviewApi'
import type { MartsLoad } from './useMarts'

type Props = { load: MartsLoad<Trends>; onRetry: () => void }

const count = (n: number) => n.toLocaleString('en-US')
const cell = (value: number | null, digits: number) =>
  value === null ? '—' : formatNumber(value, digits)
const percent = (ratio: number | null) => (ratio === null ? null : ratio * 100)

export default function DailyMetrics({ load, onRetry }: Props) {
  const days = load.kind === 'ready' ? load.data.items : []
  return (
    <section aria-labelledby="daily-title">
      <h2 id="daily-title">
        Daily metrics <span className="badge historical">Historical</span>
      </h2>
      <MartsState load={load} what="daily metrics" onRetry={onRetry} />

      {load.kind === 'ready' && (
        <>
          <p className="note">Marts updated {load.data.updated_at} (UTC)</p>
          {days.length === 0 ? (
            <p>No daily data yet.</p>
          ) : (
            <>
              <div className="charts">
                <LineChart
                  title="Oil temperature (daily average)"
                  unit="°C"
                  digits={1}
                  series={1}
                  points={days.map((d) => ({ date: d.date, value: d.avg_oil_temperature }))}
                />
                <LineChart
                  title="Reservoir pressure (daily average)"
                  unit="bar"
                  digits={2}
                  series={2}
                  points={days.map((d) => ({ date: d.date, value: d.avg_reservoirs }))}
                />
                <LineChart
                  title="Motor current (daily average)"
                  unit="A"
                  digits={2}
                  series={1}
                  points={days.map((d) => ({ date: d.date, value: d.avg_motor_current }))}
                />
                <LineChart
                  title="COMP signal on (share of readings)"
                  unit="%"
                  digits={1}
                  series={2}
                  points={days.map((d) => ({ date: d.date, value: percent(d.comp_on_ratio) }))}
                />
              </div>
              <p className="note">
                COMP is the air intake valve signal: on means no air intake (compressor off or
                offloaded).
              </p>
              <div className="scroll-x">
                <table>
                  <caption>Every day with readings, newest first</caption>
                  <thead>
                    <tr>
                      <th scope="col">Date (UTC)</th>
                      <th scope="col">Readings</th>
                      <th scope="col">Oil temperature (°C)</th>
                      <th scope="col">Reservoir pressure (bar)</th>
                      <th scope="col">Motor current (A)</th>
                      <th scope="col">COMP on (%)</th>
                      <th scope="col">Longest gap (s)</th>
                      <th scope="col">Anomalies</th>
                      <th scope="col">Failure window</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[...days].reverse().map((d) => (
                      <tr key={d.date}>
                        <th scope="row">{d.date}</th>
                        <td>{count(d.reading_count)}</td>
                        <td>{cell(d.avg_oil_temperature, 1)}</td>
                        <td>{cell(d.avg_reservoirs, 2)}</td>
                        <td>{cell(d.avg_motor_current, 2)}</td>
                        <td>{cell(percent(d.comp_on_ratio), 1)}</td>
                        <td>{d.max_gap_seconds === null ? '—' : count(d.max_gap_seconds)}</td>
                        <td>{count(d.anomaly_count)}</td>
                        <td>{d.in_failure_window ? 'Yes' : 'No'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
        </>
      )}
    </section>
  )
}
