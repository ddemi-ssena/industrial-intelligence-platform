import { fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { SensorStat } from './analyticsApi'
import AnalyticsPage from './AnalyticsPage'
import { MACHINE, PERFORMANCE, trendDay } from './test/data'
import { FakeEventSource, json, stubApi } from './test/fakes'

const TRENDS_URL = '/api/analytics/trends'
const STATS_URL = '/api/analytics/sensor-stats'
const NOT_BUILT = { detail: 'analytics not built; run the ELT chain' }
const UNAVAILABLE = { detail: 'analytics unavailable' }
const DAYS = [
  trendDay('2020-04-16', {
    reading_count: 1000,
    avg_oil_temperature: 50,
    anomaly_count: 10,
    max_gap_seconds: null,
  }),
  trendDay('2020-04-17', {
    reading_count: 3000,
    avg_oil_temperature: 60,
    anomaly_count: 2,
    comp_on_ratio: null,
  }),
  trendDay('2020-04-18', {
    reading_count: 2000,
    avg_oil_temperature: 70,
    avg_motor_current: 3,
    anomaly_count: 100,
    max_gap_seconds: 1902,
    in_failure_window: true,
  }),
]
const trends = (items = DAYS) => ({ items, updated_at: '2026-12-28T15:44:37Z' })

function stat(sensor: string, overrides: Partial<SensorStat> = {}): SensorStat {
  return {
    machine_id: MACHINE,
    sensor,
    kind: 'analog',
    reading_count: 74909,
    day_count: 19,
    min: -0.032,
    max: 10.676,
    avg: 1.3677,
    stddev: 3.2509,
    ...overrides,
  }
}
const STATS = {
  items: [
    stat('TP2'),
    stat('Oil_temperature', { reading_count: 1, stddev: null }),
    stat('COMP', { kind: 'digital', min: 0, max: 1, avg: 0.8375, stddev: 0.37 }),
  ],
  updated_at: '2026-12-28T15:44:38Z',
}
const machines = (simulated = false) => ({
  items: [{ machine_id: MACHINE, name: 'MetroPT-3 air compressor', source: 'metropt3', simulated }],
})

type Routes = Parameters<typeof stubApi>[0]

function renderPage(routes: Routes = {}) {
  const fetchMock = stubApi({
    [TRENDS_URL]: json(trends()),
    [STATS_URL]: json(STATS),
    '/api/models/performance': json(PERFORMANCE),
    '/api/machines': json(machines()),
    ...routes,
  })
  render(<AnalyticsPage />, { wrapper: MemoryRouter })
  return fetchMock
}

const region = (name: RegExp) => screen.findByRole('region', { name })
const cells = (row: HTMLElement) => within(row).getAllByRole('cell').map((c) => c.textContent)

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('Analytics: daily metrics', () => {
  it('shows loading, then the charts and every day, newest first, from one request', async () => {
    const fetchMock = renderPage()
    expect(screen.getByText('Loading daily metrics…')).toBeInTheDocument()
    const daily = await region(/^Daily metrics/)
    for (const name of [/^Oil temperature/, /^Reservoir pressure/, /^Motor current/, /^COMP signal/]) {
      expect(await within(daily).findByRole('img', { name })).toBeInTheDocument()
    }
    const table = within(daily).getByRole('table', { name: 'Every day with readings, newest first' })
    const rows = within(table).getAllByRole('row').slice(1)
    expect(rows.map((r) => within(r).getByRole('rowheader').textContent)).toEqual([
      '2020-04-18',
      '2020-04-17',
      '2020-04-16',
    ])
    expect(cells(rows[0])).toEqual(['2,000', '70', '8.9', '3', '80', '1,902', '100', 'Yes'])
    expect(cells(rows[1])).toEqual(['3,000', '60', '8.9', '4', '—', '10', '2', 'No'])
    expect(cells(rows[2])[5]).toBe('—')
    expect(within(daily).getByText(/Marts updated 2026-12-28T15:44:37Z/)).toBeInTheDocument()
    const anomalies = await region(/^Anomaly trends/)
    expect(within(anomalies).getByRole('img', { name: /^Anomalies per day: 3 days/ })).toBeInTheDocument()
    expect(fetchMock.mock.calls.filter(([url]) => url.startsWith(TRENDS_URL))).toHaveLength(1)
    expect(FakeEventSource.instances).toHaveLength(0)
  })

  it('names the machine and labels a simulated one', async () => {
    renderPage({ '/api/machines': json(machines(true)) })
    expect(await screen.findByText('Simulated')).toBeInTheDocument()
    expect(screen.getByText(/MetroPT-3 air compressor/)).toBeInTheDocument()
  })

  it('shows the empty state without a comparison', async () => {
    renderPage({ [TRENDS_URL]: json(trends([])) })
    expect(await screen.findByText('No daily data yet.')).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: /compared/ })).not.toBeInTheDocument()
  })

  it('says the marts are not built, in both sections', async () => {
    renderPage({ [TRENDS_URL]: json(NOT_BUILT, 503), [STATS_URL]: json(NOT_BUILT, 503) })
    expect(await screen.findAllByText(/analytics are not built yet/)).toHaveLength(2)
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('retries after an error, while the sensor statistics stay', async () => {
    let n = 0
    renderPage({ [TRENDS_URL]: () => (++n === 1 ? json(UNAVAILABLE, 503) : json(trends())) })
    const daily = await region(/^Daily metrics/)
    expect(await within(daily).findByRole('alert')).toHaveTextContent('HTTP 503: analytics unavailable')
    const stats = await region(/^Sensor statistics/)
    expect(await within(stats).findByRole('rowheader', { name: 'TP2' })).toBeInTheDocument()
    fireEvent.click(within(daily).getByRole('button', { name: 'Retry' }))
    expect(await within(daily).findByRole('img', { name: /^Oil temperature/ })).toBeInTheDocument()
  })
})

describe('Analytics: failure-window comparison', () => {
  it('shows both groups, the signed difference and the single-day note', async () => {
    renderPage()
    const section = await region(/^Failure-window days compared/)
    const row = (name: string) => cells(within(section).getByRole('row', { name: new RegExp(`^${name}`) }))
    expect(row('Days')).toEqual(['1', '2', ''])
    expect(row('Readings')).toEqual(['2,000', '4,000', ''])
    expect(row('Mean oil temperature')).toEqual(['70', '57.5', '+12.5'])
    expect(row('Mean reservoir pressure')).toEqual(['8.9', '8.9', '0'])
    expect(row('Mean motor current')).toEqual(['3', '4', '−1'])
    expect(row('COMP signal on')).toEqual(['80', '80', '0'])
    expect(row('Anomalies per 1,000')).toEqual(['50', '3', '+47'])
    expect(within(section).getByText(/1 day in a documented failure window, 2 days outside/))
      .toHaveTextContent(/taken before rounding\. One group .* may only reflect that day/)
  })

  it('drops the note once both groups have two days', async () => {
    const more = [...DAYS, trendDay('2020-04-19', { in_failure_window: true })]
    renderPage({ [TRENDS_URL]: json(trends(more)) })
    const section = await region(/^Failure-window days compared/)
    expect(within(section).getByText(/2 days in a documented failure window/)).not.toHaveTextContent(
      'may only reflect',
    )
  })

  it.each([
    [DAYS.slice(0, 2), /^No day with readings overlaps/],
    [DAYS.slice(2), /^Every day with readings overlaps/],
  ])('says which group is empty instead of a table', async (days, text) => {
    renderPage({ [TRENDS_URL]: json(trends(days)) })
    const section = await region(/^Failure-window days compared/)
    expect(within(section).getByText(text)).toBeInTheDocument()
    expect(within(section).queryByRole('table')).not.toBeInTheDocument()
  })
})

describe('Analytics: sensor statistics', () => {
  it('shows analog statistics with units and digital shares', async () => {
    renderPage()
    expect(screen.getByText('Loading sensor statistics…')).toBeInTheDocument()
    const section = await region(/^Sensor statistics/)
    const analog = await within(section).findByRole('table', { name: /^Analog sensors/ })
    const digital = within(section).getByRole('table', { name: /^Digital sensors/ })
    expect(cells(within(analog).getByRole('row', { name: /^TP2/ }))).toEqual([
      'bar', '74,909', '-0.032', '10.676', '1.368', '3.251',
    ])
    const oil = cells(within(analog).getByRole('row', { name: /^Oil_temperature/ }))
    expect([oil[0], oil[5]]).toEqual(['°C', '—'])
    expect(within(analog).queryByText('COMP')).not.toBeInTheDocument()
    expect(cells(within(digital).getByRole('row', { name: /^COMP/ }))).toEqual(['74,909', '83.8'])
  })

  it('retries after an error, while the daily metrics stay', async () => {
    let n = 0
    renderPage({ [STATS_URL]: () => (++n === 1 ? json(UNAVAILABLE, 503) : json(STATS)) })
    const section = await region(/^Sensor statistics/)
    fireEvent.click(await within(section).findByRole('button', { name: 'Retry' }))
    expect(await within(section).findByRole('rowheader', { name: 'TP2' })).toBeInTheDocument()
    expect(screen.getByRole('img', { name: /^Oil temperature/ })).toBeInTheDocument()
  })

  it('shows the empty state', async () => {
    renderPage({ [STATS_URL]: json({ ...STATS, items: [] }) })
    expect(await screen.findByText('No sensor data yet.')).toBeInTheDocument()
  })
})

describe('Analytics: model performance', () => {
  it('shows the registry section', async () => {
    renderPage()
    expect(
      await screen.findByText('iip_anomaly_detector: champion v1 (isolation_forest)'),
    ).toBeInTheDocument()
  })
})
