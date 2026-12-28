// Small hand-drawn SVG charts for the Overview (feature 22): one series per chart, one y axis,
// a UTC calendar-day x axis. Each chart is an image with a summary label, a <title> per mark as
// its hover tooltip, and the same data as a table in a <details> below it.
import { useId } from 'react'
import {
  type DayPoint,
  dayNumber,
  formatNumber,
  linear,
  monthLabel,
  monthStarts,
  niceTicks,
  runs,
} from './chartScale'

const W = 560
const H = 216
const M = { top: 26, right: 12, bottom: 26, left: 48 }

/** The unit's own line above the top tick, so a long unit never covers the tick's number. */
const UNIT_Y = 10

const dayCount = (n: number) => `${n} ${n === 1 ? 'day' : 'days'}`

type Axes = {
  x: (date: string) => number
  y: (value: number) => number
  ticks: number[]
  first: string
  last: string
}

function axes(dates: string[], values: number[], pad: number, fromZero: boolean): Axes {
  const first = dates[0]
  const last = dates[dates.length - 1]
  const min = fromZero ? 0 : Math.min(...values)
  const ticks = niceTicks(min, Math.max(...values))
  const x = linear([dayNumber(first) - pad, dayNumber(last) + pad], [M.left, W - M.right])
  const y = linear([ticks[0], ticks[ticks.length - 1]], [H - M.bottom, M.top])
  return { x: (date) => x(dayNumber(date)), y, ticks, first, last }
}

function Frame({ a, unit, digits }: { a: Axes; unit: string; digits: number }) {
  return (
    <g aria-hidden="true">
      {a.ticks.map((t) => (
        <g key={t}>
          <line className="grid" x1={M.left} x2={W - M.right} y1={a.y(t)} y2={a.y(t)} />
          <text x={M.left - 6} y={a.y(t)} dy="0.32em" textAnchor="end">
            {formatNumber(t, digits)}
          </text>
        </g>
      ))}
      <text x={4} y={UNIT_Y} dy="0.32em">
        {unit}
      </text>
      <line className="axis" x1={M.left} x2={W - M.right} y1={H - M.bottom} y2={H - M.bottom} />
      {monthStarts(a.first, a.last).map((d) => (
        <text key={d} x={a.x(d)} y={H - M.bottom + 16} textAnchor="middle">
          {monthLabel(d)}
        </text>
      ))}
    </g>
  )
}

function DataTable({ title, unit, rows }: { title: string; unit: string; rows: [string, string][] }) {
  return (
    <details>
      <summary>Show the data as a table</summary>
      <table>
        <caption>{title}</caption>
        <thead>
          <tr>
            <th scope="col">Date (UTC)</th>
            <th scope="col">{unit}</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(([date, value]) => (
            <tr key={date}>
              <th scope="row">{date}</th>
              <td>{value}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </details>
  )
}

type LineProps = {
  title: string
  unit: string
  points: DayPoint[]
  digits: number
  series: 1 | 2
}

export function LineChart({ title, unit, points, digits, series }: LineProps) {
  const known = points.filter((p): p is { date: string; value: number } => p.value !== null)
  const fmt = (v: number) => formatNumber(v, digits)
  const rows: [string, string][] = points.map((p) => [p.date, p.value === null ? '—' : fmt(p.value)])
  if (!known.length) {
    return (
      <figure className="chart">
        <h3>{title}</h3>
        <p className="note">No values for this measure.</p>
      </figure>
    )
  }
  const a = axes(
    known.map((p) => p.date),
    known.map((p) => p.value),
    0,
    false,
  )
  const values = known.map((p) => p.value)
  const label =
    `${title}, ${unit}: ${dayCount(known.length)} from ${a.first} to ${a.last}, ` +
    `between ${fmt(Math.min(...values))} and ${fmt(Math.max(...values))}`
  return (
    <figure className="chart">
      <h3>{title}</h3>
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={label}>
        <Frame a={a} unit={unit} digits={digits} />
        {runs(points).map((run) =>
          run.length > 1 ? (
            <path
              key={run[0].date}
              className={`line series-${series}`}
              d={run
                .map((p, i) => `${i ? 'L' : 'M'}${a.x(p.date)},${a.y(p.value as number)}`)
                .join(' ')}
            />
          ) : null,
        )}
        {known.map((p) => (
          <g key={p.date} data-date={p.date}>
            <circle className={`point series-${series}`} cx={a.x(p.date)} cy={a.y(p.value)} r={4} />
            <circle className="hit" cx={a.x(p.date)} cy={a.y(p.value)} r={10}>
              <title>{`${p.date}: ${fmt(p.value)} ${unit}`}</title>
            </circle>
          </g>
        ))}
      </svg>
      <DataTable title={title} unit={unit} rows={rows} />
    </figure>
  )
}

export type BarDay = { date: string; value: number; marked: boolean }

type BarProps = {
  title: string
  unit: string
  days: BarDay[]
  markedLabel: string
  valueLabel: string
}

function barPath(x: number, top: number, w: number, base: number): string {
  const r = Math.min(4, w / 2, base - top)
  return (
    `M${x},${base} V${top + r} Q${x},${top} ${x + r},${top} H${x + w - r} ` +
    `Q${x + w},${top} ${x + w},${top + r} V${base} Z`
  )
}

export function BarChart({ title, unit, days, markedLabel, valueLabel }: BarProps) {
  const hatch = `hatch-${useId().replace(/:/g, '')}`
  if (!days.length) return null
  const a = axes(
    days.map((d) => d.date),
    days.map((d) => d.value),
    0.5,
    true,
  )
  const span = dayNumber(a.last) - dayNumber(a.first) + 1
  const slot = (W - M.left - M.right) / span
  const w = Math.max(2, Math.min(12, slot - 2)) // a 2px surface gap between neighbours
  const base = H - M.bottom
  const marked = days.filter((d) => d.marked).length
  const label =
    `${title}: ${dayCount(days.length)} from ${a.first} to ${a.last}, ` +
    `${days.reduce((s, d) => s + d.value, 0)} ${unit} in all, at most ${Math.max(
      ...days.map((d) => d.value),
    )} on one day; ${marked} ${marked === 1 ? 'day overlaps' : 'days overlap'} a documented failure`
  const swatch = (failure: boolean) => (
    <svg viewBox="0 0 14 14" aria-hidden="true">
      <rect className={`bar${failure ? ' failure' : ''}`} width="14" height="14" rx="3" />
      {failure && <rect width="14" height="14" rx="3" fill={`url(#${hatch})`} />}
    </svg>
  )
  return (
    <figure className="chart">
      <h3>{title}</h3>
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={label}>
        <defs>
          <pattern id={hatch} width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <line className="hatch-line" x1="0" y1="0" x2="0" y2="6" />
          </pattern>
        </defs>
        <Frame a={a} unit={unit} digits={0} />
        {days.map((d) => {
          const x = a.x(d.date) - w / 2
          const top = a.y(d.value)
          return (
            <g key={d.date} data-date={d.date} data-marked={d.marked || undefined}>
              {d.value > 0 && (
                <>
                  <path className={`bar${d.marked ? ' failure' : ''}`} d={barPath(x, top, w, base)} />
                  {d.marked && <path d={barPath(x, top, w, base)} fill={`url(#${hatch})`} />}
                </>
              )}
              <rect className="hit" x={a.x(d.date) - slot / 2} y={M.top} width={slot} height={base - M.top}>
                <title>
                  {`${d.date}: ${d.value} ${unit}${d.marked ? ` (${markedLabel.toLowerCase()})` : ''}`}
                </title>
              </rect>
            </g>
          )
        })}
      </svg>
      <ul className="legend">
        <li>
          {swatch(false)}
          {valueLabel}
        </li>
        <li>
          {swatch(true)}
          {markedLabel}
        </li>
      </ul>
      <DataTable
        title={title}
        unit={unit}
        rows={days.map((d) => [d.date, `${d.value}${d.marked ? ` (${markedLabel.toLowerCase()})` : ''}`])}
      />
    </figure>
  )
}
