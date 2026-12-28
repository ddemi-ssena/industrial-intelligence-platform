// Days overlapping a documented failure window against all other days, with how many days each
// group rests on. Descriptive only: no significance test and no health level.
import { compareFailureDays, type DayGroup, type Measure } from './analyticsApi'
import { formatNumber } from './chartScale'
import type { TrendDay } from './overviewApi'

type Row = { label: string; digits: number; value: (group: DayGroup) => number | null }

const mean = (measure: Measure, factor = 1) => (group: DayGroup) => {
  const value = group.means[measure]
  return value === null ? null : value * factor
}

const ROWS: Row[] = [
  { label: 'Mean oil temperature (°C)', digits: 1, value: mean('avg_oil_temperature') },
  { label: 'Mean reservoir pressure (bar)', digits: 2, value: mean('avg_reservoirs') },
  { label: 'Mean motor current (A)', digits: 2, value: mean('avg_motor_current') },
  { label: 'COMP signal on (% of readings)', digits: 1, value: mean('comp_on_ratio', 100) },
  { label: 'Anomalies per 1,000 readings', digits: 1, value: (g) => g.anomaliesPer1000 },
]

const count = (n: number) => n.toLocaleString('en-US')
const dayCount = (n: number) => `${count(n)} ${n === 1 ? 'day' : 'days'}`
const cell = (value: number | null, digits: number) =>
  value === null ? '—' : formatNumber(value, digits)

function difference(a: number | null, b: number | null, digits: number): string {
  if (a === null || b === null) return '—'
  const text = formatNumber(Math.abs(a - b), digits)
  if (Number(text.replace(/,/g, '')) === 0) return text // rounds to zero: no sign
  return `${a > b ? '+' : '−'}${text}`
}

export default function FailureComparison({ days }: { days: TrendDay[] }) {
  const { failure, other } = compareFailureDays(days)
  return (
    <section aria-labelledby="comparison-title">
      <h2 id="comparison-title">
        Failure-window days compared <span className="badge historical">Historical</span>
      </h2>
      {failure.days === 0 && (
        <p>No day with readings overlaps a documented failure window, so there is nothing to compare.</p>
      )}
      {other.days === 0 && (
        <p>Every day with readings overlaps a documented failure window, so there is nothing to compare.</p>
      )}
      {failure.days > 0 && other.days > 0 && (
        <>
          <p className="note">
            {dayCount(failure.days)} in a documented failure window, {dayCount(other.days)} outside.
            A day counts as a failure-window day when any part of it overlaps a documented failure.
            Differences are taken before rounding.
            {(failure.days < 2 || other.days < 2) &&
              ' One group is a single day, so the difference may only reflect that day.'}
          </p>
          <div className="scroll-x">
            <table>
              <caption>Failure-window days and all other days</caption>
              <thead>
                <tr>
                  <th scope="col">Measure</th>
                  <th scope="col">Failure-window days</th>
                  <th scope="col">All other days</th>
                  <th scope="col">Difference</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <th scope="row">Days</th>
                  <td>{count(failure.days)}</td>
                  <td>{count(other.days)}</td>
                  <td />
                </tr>
                <tr>
                  <th scope="row">Readings</th>
                  <td>{count(failure.readings)}</td>
                  <td>{count(other.readings)}</td>
                  <td />
                </tr>
                {ROWS.map(({ label, digits, value }) => (
                  <tr key={label}>
                    <th scope="row">{label}</th>
                    <td>{cell(value(failure), digits)}</td>
                    <td>{cell(value(other), digits)}</td>
                    <td>{difference(value(failure), value(other), digits)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  )
}
