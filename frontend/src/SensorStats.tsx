// Statistics of all 15 sensors over every stored day (`/api/analytics/sensor-stats`).
import { ANALOG_UNITS, type SensorStatsBody } from './analyticsApi'
import { formatNumber } from './chartScale'
import MartsState from './MartsState'
import type { MartsLoad } from './useMarts'

type Props = { load: MartsLoad<SensorStatsBody>; onRetry: () => void }

const count = (n: number) => n.toLocaleString('en-US')
const fixed = (value: number) => formatNumber(value, 3)

export default function SensorStats({ load, onRetry }: Props) {
  const items = load.kind === 'ready' ? load.data.items : []
  return (
    <section aria-labelledby="sensor-stats-title">
      <h2 id="sensor-stats-title">
        Sensor statistics <span className="badge historical">Historical</span>
      </h2>
      <MartsState load={load} what="sensor statistics" onRetry={onRetry} />

      {load.kind === 'ready' && (
        <>
          <p className="note">Marts updated {load.data.updated_at} (UTC)</p>
          {items.length === 0 ? (
            <p>No sensor data yet.</p>
          ) : (
            <>
              <div className="scroll-x">
                <table>
                  <caption>Analog sensors, over all stored readings</caption>
                  <thead>
                    <tr>
                      <th scope="col">Sensor</th>
                      <th scope="col">Unit</th>
                      <th scope="col">Readings</th>
                      <th scope="col">Min</th>
                      <th scope="col">Max</th>
                      <th scope="col">Mean</th>
                      <th scope="col">Standard deviation</th>
                    </tr>
                  </thead>
                  <tbody>
                    {items
                      .filter((s) => s.kind === 'analog')
                      .map((s) => (
                        <tr key={s.sensor}>
                          <th scope="row">{s.sensor}</th>
                          <td>{ANALOG_UNITS[s.sensor] ?? '—'}</td>
                          <td>{count(s.reading_count)}</td>
                          <td>{fixed(s.min)}</td>
                          <td>{fixed(s.max)}</td>
                          <td>{fixed(s.avg)}</td>
                          <td>{s.stddev === null ? '—' : fixed(s.stddev)}</td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              </div>
              <div className="scroll-x">
                <table>
                  <caption>Digital sensors, over all stored readings</caption>
                  <thead>
                    <tr>
                      <th scope="col">Sensor</th>
                      <th scope="col">Readings</th>
                      <th scope="col">Readings at 1 (%)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {items
                      .filter((s) => s.kind === 'digital')
                      .map((s) => (
                        <tr key={s.sensor}>
                          <th scope="row">{s.sensor}</th>
                          <td>{count(s.reading_count)}</td>
                          <td>{formatNumber(s.avg * 100, 1)}</td>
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
