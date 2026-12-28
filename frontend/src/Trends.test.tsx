import { fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { TrendDay } from './overviewApi'
import { MACHINE } from './test/data'
import { json, stubApi } from './test/fakes'
import Trends from './Trends'

const URL = '/api/analytics/trends'

function day(date: string, overrides: Partial<TrendDay> = {}): TrendDay {
  return {
    machine_id: MACHINE,
    date,
    reading_count: 8640,
    first_reading: `${date}T00:00:00Z`,
    last_reading: `${date}T23:59:50Z`,
    max_gap_seconds: 10,
    in_failure_window: false,
    anomaly_count: 3,
    avg_oil_temperature: 62.5,
    avg_motor_current: 2.2,
    avg_reservoirs: 8.75,
    comp_on_ratio: 0.5,
    ...overrides,
  }
}

const TRENDS = {
  items: [
    day('2020-04-18', { avg_oil_temperature: 60 }),
    day('2020-04-19', { avg_oil_temperature: 65, in_failure_window: true, anomaly_count: 40 }),
    day('2020-04-25', { avg_oil_temperature: 70, anomaly_count: 0 }),
  ],
  updated_at: '2026-12-25T15:44:37Z',
}

afterEach(() => {
  vi.unstubAllGlobals()
})

const chart = (name: RegExp) => screen.getByRole('img', { name })

describe('Trends', () => {
  it('draws the three charts for the machine, labelled as historical', async () => {
    const fetchMock = stubApi({ [URL]: json(TRENDS) })
    render(<Trends />)
    expect(screen.getByText('Loading trends…')).toBeInTheDocument()
    expect(await screen.findByText(/Marts updated 2026-12-25T15:44:37Z/)).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(`${URL}?machine_id=${MACHINE}`)
    expect(screen.getByText('Historical', { selector: '.badge' })).toBeInTheDocument()
    expect(
      chart(/^Oil temperature \(daily average\), °C: 3 days from 2020-04-18 to 2020-04-25, between 60 and 70$/),
    ).toBeInTheDocument()
    expect(chart(/^Reservoir pressure/)).toBeInTheDocument()
    expect(chart(/^Anomalies per day: 3 days .* 43 anomalies in all, at most 40 on one day; 1 day overlaps/)).toBeInTheDocument()
  })

  it('breaks the line at a gap and draws an isolated day as a dot', async () => {
    stubApi({ [URL]: json(TRENDS) })
    render(<Trends />)
    const svg = await screen.findByRole('img', { name: /^Oil temperature/ })
    expect(svg.querySelectorAll('path.line')).toHaveLength(1) // 18-19 only; 25 is alone
    expect(svg.querySelectorAll('circle.point')).toHaveLength(3)
    expect(svg.querySelector('[data-date="2020-04-19"] title')).toHaveTextContent(
      '2020-04-19: 65 °C',
    )
  })

  it('marks failure-window days by texture and legend, not colour alone', async () => {
    stubApi({ [URL]: json(TRENDS) })
    render(<Trends />)
    const svg = await screen.findByRole('img', { name: /^Anomalies per day/ })
    const marked = svg.querySelector('[data-date="2020-04-19"]') as Element
    expect(marked.querySelector('path.bar.failure')).not.toBeNull()
    expect(marked.querySelector('path[fill^="url(#"]')).not.toBeNull()
    expect(svg.querySelector('[data-date="2020-04-25"] path')).toBeNull() // zero: no bar
    expect(screen.getByText('Day overlaps a documented failure')).toBeInTheDocument()
  })

  it('puts the unit on its own line above the top tick', async () => {
    stubApi({ [URL]: json(TRENDS) })
    render(<Trends />)
    for (const [name, unit] of [
      [/^Oil temperature/, '°C'],
      [/^Reservoir pressure/, 'bar'],
      [/^Anomalies per day/, 'anomalies'],
    ] as const) {
      const svg = await screen.findByRole('img', { name })
      const y = (el: Element) => Number(el.getAttribute('y'))
      const ticks = [...svg.querySelectorAll('text[text-anchor="end"]')].map(y)
      const label = [...svg.querySelectorAll('text')].find((t) => t.textContent === unit) as Element
      // 11px text: more than one line apart. Nothing may leave the top of the image either.
      expect(Math.min(...ticks) - y(label)).toBeGreaterThan(13)
      expect(y(label)).toBeGreaterThan(5)
    }
  })

  it('describes a single day in the singular', async () => {
    stubApi({ [URL]: json({ ...TRENDS, items: [day('2020-04-18')] }) })
    render(<Trends />)
    expect(await screen.findByRole('img', { name: /^Oil temperature .*: 1 day from/ })).toBeInTheDocument()
    expect(chart(/^Anomalies per day: 1 day from/)).toBeInTheDocument()
  })

  it('offers each chart as a table', async () => {
    stubApi({ [URL]: json(TRENDS) })
    render(<Trends />)
    const table = await screen.findByRole('table', { name: 'Anomalies per day', hidden: true })
    expect(within(table).getByRole('row', { name: /2020-04-19 40 \(day overlaps/, hidden: true })).toBeInTheDocument()
    expect(screen.getAllByText('Show the data as a table')).toHaveLength(3)
  })

  it('says when there is no daily data', async () => {
    stubApi({ [URL]: json({ items: [], updated_at: '2026-12-25T15:44:37Z' }) })
    render(<Trends />)
    expect(await screen.findByText('No daily data yet.')).toBeInTheDocument()
  })

  it('explains that the marts are not built, without an alert', async () => {
    stubApi({ [URL]: json({ detail: 'analytics not built; run the ELT chain' }, 503) })
    render(<Trends />)
    expect(await screen.findByText(/daily analytics are not built yet/)).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('shows another error with Retry', async () => {
    let calls = 0
    stubApi({
      [URL]: () => (++calls === 1 ? json({ detail: 'analytics unavailable' }, 503) : json(TRENDS)),
    })
    render(<Trends />)
    expect(await screen.findByRole('alert')).toHaveTextContent('HTTP 503: analytics unavailable')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('img', { name: /^Oil temperature/ })).toBeInTheDocument()
  })
})
