import { act, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import AnomaliesPage from './AnomaliesPage'
import { anomalyEvent, anomalyRecord, MACHINE, PERFORMANCE, trendDay } from './test/data'
import { FakeEventSource, json, stubApi } from './test/fakes'

const LIST_URL = '/api/anomalies'
const MODEL_URL = '/api/models/performance'
const TRENDS_URL = '/api/analytics/trends'
const MACHINES = {
  items: [{ machine_id: MACHINE, name: 'MetroPT-3 air compressor', source: 'metropt3', simulated: false }],
}
const TRENDS = {
  items: [
    trendDay('2020-04-17', { anomaly_count: 3 }),
    trendDay('2020-04-18', { anomaly_count: 40, in_failure_window: true }),
  ],
  updated_at: '2026-12-25T15:44:37Z',
}

const page = (items: ReturnType<typeof anomalyRecord>[], next: string | null = null) => ({
  order: 'desc',
  limit: 50,
  items,
  next_cursor: next,
})
const A2 = anomalyRecord('mp3-2', '2020-06-05T10:00:10Z', { score: 0.91 })
const A1 = anomalyRecord('mp3-1', '2020-06-05T10:00:00Z', { model_version: '2' })
const A0 = anomalyRecord('mp3-0', '2020-06-04T09:00:00Z')

type Routes = Parameters<typeof stubApi>[0]

function renderPage(routes: Routes = {}) {
  const fetchMock = stubApi({
    [LIST_URL]: json(page([A2, A1])),
    [MODEL_URL]: json(PERFORMANCE),
    [TRENDS_URL]: json(TRENDS),
    '/api/machines': json(MACHINES),
    ...routes,
  })
  render(<AnomaliesPage />, { wrapper: MemoryRouter })
  return fetchMock
}

const region = (name: RegExp | string) => screen.getByRole('region', { name })
const listTable = () => screen.findByRole('table', { name: 'Anomalies, newest first' })
const bodyRows = (table: HTMLElement) => within(table).getAllByRole('row').slice(1)
const calls = (mock: ReturnType<typeof stubApi>, path: string) =>
  mock.mock.calls.filter(([url]) => url.split('?')[0] === path)

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('Anomaly Detection: list', () => {
  it('shows loading, then the rows with names, scores and the champion mark', async () => {
    renderPage()
    expect(screen.getByText('Loading anomalies…')).toBeInTheDocument()
    const table = await listTable()
    const rows = bodyRows(table)
    expect(rows).toHaveLength(2)
    expect(within(rows[0]).getByText('0.910')).toBeInTheDocument()
    expect(await within(rows[0]).findByText('MetroPT-3 air compressor')).toBeInTheDocument()
    expect(await within(rows[0]).findByText('iip_anomaly_detector v1 (champion)')).toBeInTheDocument()
    expect(within(rows[1]).getByText('iip_anomaly_detector v2')).toBeInTheDocument()
    expect(screen.getByText('2 anomalies shown')).toBeInTheDocument()
    expect(within(region(/^Anomalies Live/)).getByText('Live', { selector: '.badge' })).toBeInTheDocument()
  })

  it('shows the empty state', async () => {
    renderPage({ [LIST_URL]: json(page([])) })
    expect(await screen.findByText(/No anomalies recorded yet/)).toBeInTheDocument()
  })

  it('shows a first-load error with Retry', async () => {
    let n = 0
    renderPage({
      [LIST_URL]: () => (++n === 1 ? json({ detail: 'history unavailable' }, 503) : json(page([A2]))),
    })
    const list = await screen.findByRole('region', { name: /^Anomalies/ })
    expect(await within(list).findByRole('alert')).toHaveTextContent('HTTP 503: history unavailable')
    fireEvent.click(within(list).getByRole('button', { name: 'Retry' }))
    expect(bodyRows(await listTable())).toHaveLength(1)
  })

  it('pages with next_cursor and keeps the rows when an older page fails', async () => {
    let n = 0
    const fetchMock = renderPage({
      [LIST_URL]: () =>
        ++n === 1
          ? json(page([A2, A1], 'CURSOR+1'))
          : n === 2
            ? json({ detail: 'history unavailable' }, 503)
            : json(page([A0])),
    })
    const table = await listTable()
    const list = region(/^Anomalies/)
    fireEvent.click(within(list).getByRole('button', { name: 'Load older anomalies' }))
    expect(await within(list).findByRole('alert')).toHaveTextContent(
      'Could not load older anomalies (HTTP 503: history unavailable)',
    )
    expect(bodyRows(table)).toHaveLength(2)
    fireEvent.click(within(list).getByRole('button', { name: 'Retry' }))
    expect(await within(table).findByText(A0.timestamp)).toBeInTheDocument()
    expect(bodyRows(table)).toHaveLength(3)
    expect(within(list).queryByRole('button', { name: /Load older/ })).not.toBeInTheDocument()
    expect(calls(fetchMock, LIST_URL)[2][0]).toContain('cursor=CURSOR%2B1')
  })

  it('adds a live anomaly at the top once, and a reconnect keeps the older rows', async () => {
    let n = 0
    renderPage({
      [LIST_URL]: () =>
        json(
          ++n === 1
            ? page([A2, A1], 'CURSOR')
            : n === 2
              ? page([A0])
              : page([anomalyRecord('mp3-4', '2020-06-06T00:00:00Z'), A2], 'C2'),
        ),
    })
    const table = await listTable()
    fireEvent.click(screen.getByRole('button', { name: 'Load older anomalies' }))
    await within(table).findByText(A0.timestamp)
    const live = anomalyEvent('mp3-3', 1299, { timestamp: '2020-06-05T11:00:00Z' })
    act(() => FakeEventSource.latest().emit('anomaly', live))
    act(() => FakeEventSource.latest().emit('anomaly', live))
    expect(bodyRows(table)).toHaveLength(4)
    expect(within(bodyRows(table)[0]).getByText('2020-06-05T11:00:00Z')).toBeInTheDocument()
    await act(async () => FakeEventSource.latest().open())
    expect(screen.getByRole('status')).toHaveTextContent('Live stream connected')
    const times = bodyRows(table).map((r) => within(r).getByRole('rowheader').textContent)
    expect(times).toEqual([
      '2020-06-06T00:00:00Z',
      '2020-06-05T11:00:00Z',
      A2.timestamp,
      A1.timestamp,
      A0.timestamp,
    ])
    expect(screen.queryByRole('button', { name: /Load older/ })).not.toBeInTheDocument()
  })
})

describe('Anomaly Detection: sensor context', () => {
  it('opens one panel at a time and closes it', async () => {
    renderPage()
    await listTable()
    const show = screen.getByRole('button', { name: `Show sensors of ${A2.timestamp}` })
    fireEvent.click(show)
    expect(show).toHaveAttribute('aria-expanded', 'true')
    expect(show).toHaveAttribute('aria-controls', 'anomaly-details')
    const panel = region('Sensor context')
    expect(within(panel).getByText('mp3-2')).toBeInTheDocument()
    expect(within(panel).getByRole('row', { name: 'TP2 -0.012' })).toBeInTheDocument()
    expect(within(panel).getByRole('row', { name: 'COMP 1' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: `Show sensors of ${A1.timestamp}` }))
    expect(within(region('Sensor context')).getByText('mp3-1')).toBeInTheDocument()
    expect(screen.getAllByRole('region', { name: 'Sensor context' })).toHaveLength(1)
    fireEvent.click(within(region('Sensor context')).getByRole('button', { name: 'Hide sensors' }))
    expect(screen.queryByRole('region', { name: 'Sensor context' })).not.toBeInTheDocument()
  })

  it("shows a live anomaly's sensor_data, the encoded machine link and text-only ids", async () => {
    renderPage({ '/api/machines': json({ items: [] }) })
    await listTable()
    const id = 'M/<b>x</b>'
    act(() =>
      FakeEventSource.latest().emit(
        'anomaly',
        anomalyEvent('mp3-9', 1, { machine_id: id, timestamp: '2020-07-01T00:00:00Z', sensor_data: { TP2: 9.5 } }),
      ),
    )
    fireEvent.click(screen.getByRole('button', { name: 'Show sensors of 2020-07-01T00:00:00Z' }))
    const panel = region('Sensor context')
    expect(within(panel).getByRole('row', { name: 'TP2 9.500' })).toBeInTheDocument()
    expect(within(panel).getByRole('link', { name: id })).toHaveAttribute(
      'href',
      `/machines/${encodeURIComponent(id)}`,
    )
    expect(document.querySelector('b')).toBeNull()
  })
})

describe('Anomaly Detection: model info', () => {
  it('shows the champion and one row per version, with — for a missing metric', async () => {
    renderPage()
    const model = await screen.findByRole('region', { name: 'Model' })
    expect(
      await within(model).findByText('iip_anomaly_detector: champion v1 (isolation_forest)'),
    ).toBeInTheDocument()
    const table = within(model).getByRole('table', { name: 'Registered versions, newest first' })
    const rows = bodyRows(table)
    expect(rows).toHaveLength(2)
    expect(within(rows[0]).getByRole('rowheader')).toHaveTextContent('v2')
    expect(within(rows[0]).getByText('—')).toBeInTheDocument()
    expect(within(rows[1]).getByRole('rowheader')).toHaveTextContent('v1 (champion)')
    expect(within(rows[1]).getByText('0.008')).toBeInTheDocument()
    expect(within(model).getByText(/not comparable/)).toBeInTheDocument()
  })

  it('shows a note when the registry is not configured', async () => {
    renderPage({
      [MODEL_URL]: json({ detail: 'model registry not configured; set MLFLOW_TRACKING_URI' }, 503),
    })
    const model = await screen.findByRole('region', { name: 'Model' })
    expect(await within(model).findByText(/model registry is not configured/)).toBeInTheDocument()
    expect(within(model).queryByRole('alert')).not.toBeInTheDocument()
    const table = await listTable()
    expect(within(bodyRows(table)[0]).getByText('iip_anomaly_detector v1')).toBeInTheDocument()
  })

  it('shows the unavailable error with a Retry, then no registered model', async () => {
    let n = 0
    renderPage({
      [MODEL_URL]: () =>
        ++n === 1
          ? json({ detail: 'model registry unavailable' }, 503)
          : json({ model_name: 'iip_anomaly_detector', champion_version: null, versions: [] }),
    })
    const model = await screen.findByRole('region', { name: 'Model' })
    expect(await within(model).findByRole('alert')).toHaveTextContent('model registry unavailable')
    fireEvent.click(within(model).getByRole('button', { name: 'Retry' }))
    expect(await within(model).findByText('No model registered yet.')).toBeInTheDocument()
  })
})

describe('Anomaly Detection: trends', () => {
  it('shows the daily chart with its table and the hatched failure day named', async () => {
    const fetchMock = renderPage()
    const trends = await screen.findByRole('region', { name: /Anomaly trends/ })
    expect(await within(trends).findByRole('img', { name: /^Anomalies per day/ })).toBeInTheDocument()
    const table = within(trends).getByRole('table', { name: 'Anomalies per day', hidden: true })
    expect(within(table).getByText('40 (day overlaps a documented failure)')).toBeInTheDocument()
    expect(within(trends).getByText(/Marts updated 2026-12-25T15:44:37Z/)).toBeInTheDocument()
    await screen.findByRole('table', { name: 'Anomalies, newest first' })
    act(() => FakeEventSource.latest().emit('anomaly', anomalyEvent('mp3-5', 3)))
    expect(calls(fetchMock, TRENDS_URL)).toHaveLength(1)
  })

  it.each([
    [json({ detail: 'analytics not built; run the ELT chain' }, 503), /analytics are not built yet/],
    [json({ ...TRENDS, items: [] }), /No daily data yet/],
  ])('shows the not-built and empty states', async (answer, text) => {
    renderPage({ [TRENDS_URL]: answer })
    const trends = await screen.findByRole('region', { name: /Anomaly trends/ })
    expect(await within(trends).findByText(text)).toBeInTheDocument()
  })

  it('shows an error with Retry', async () => {
    let n = 0
    renderPage({
      [TRENDS_URL]: () => (++n === 1 ? json({ detail: 'analytics unavailable' }, 503) : json(TRENDS)),
    })
    const trends = await screen.findByRole('region', { name: /Anomaly trends/ })
    fireEvent.click(await within(trends).findByRole('button', { name: 'Retry' }))
    expect(await within(trends).findByRole('img', { name: /^Anomalies per day/ })).toBeInTheDocument()
  })
})
