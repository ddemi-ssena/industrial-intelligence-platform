import { act, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import MachineMonitoring from './MachineMonitoring'
import {
  anomalyEvent,
  delta,
  DETAIL,
  MACHINE,
  readingsPage,
  STATUS,
  trendDay,
} from './test/data'
import { FakeEventSource, json, stubApi } from './test/fakes'

const BASE = `/api/machines/${MACHINE}`
const DETAIL_URL = BASE
const STATUS_URL = `${BASE}/status`
const READINGS_URL = `${BASE}/readings`
const TRENDS_URL = '/api/analytics/trends'

const TRENDS = {
  items: [
    trendDay('2020-04-17'),
    trendDay('2020-04-18', { in_failure_window: true }),
    trendDay('2020-04-19', { in_failure_window: true, max_gap_seconds: 902 }),
  ],
  updated_at: '2026-12-25T15:44:37Z',
}

type Routes = Parameters<typeof stubApi>[0]

function renderPage(routes: Routes = {}, machineId = MACHINE) {
  const fetchMock = stubApi({
    [DETAIL_URL]: json(DETAIL),
    [STATUS_URL]: json(STATUS),
    [READINGS_URL]: json(readingsPage(['2020-04-01T00:00:10Z'])),
    [TRENDS_URL]: json(TRENDS),
    ...routes,
  })
  render(<MachineMonitoring machineId={machineId} />, { wrapper: MemoryRouter })
  return fetchMock
}

const section = (name: RegExp) => screen.getByRole('region', { name })
const calls = (mock: ReturnType<typeof stubApi>, path: string) =>
  mock.mock.calls.filter(([url]) => url.split('?')[0] === path)

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('Machine Monitoring: identity', () => {
  it('shows loading, then the identity with the replayed label', async () => {
    renderPage()
    expect(screen.getByText('Loading the machine…')).toBeInTheDocument()
    const identity = await screen.findByRole('region', { name: /^Machine Historical/ })
    expect(within(identity).getByText('MetroPT-3 air compressor')).toBeInTheDocument()
    expect(within(identity).getByText('Recorded dataset, replayed')).toBeInTheDocument()
    expect(within(identity).getByText('TP2')).toBeInTheDocument()
    expect(
      within(identity).getByText('2020-02-01T00:00:00Z – 2020-09-01T03:59:50Z'),
    ).toBeInTheDocument()
  })

  it('labels a simulated machine and a machine with no stored reading', async () => {
    renderPage({
      [DETAIL_URL]: json({ ...DETAIL, simulated: true, first_reading: null, last_reading: null }),
    })
    expect(await screen.findByText('Simulated machine')).toBeInTheDocument()
    expect(screen.getByText('none stored')).toBeInTheDocument()
  })

  it('shows a 503 with a Retry that loads again', async () => {
    let n = 0
    renderPage({
      [DETAIL_URL]: () => (++n === 1 ? json({ detail: 'history unavailable' }, 503) : json(DETAIL)),
    })
    expect(await screen.findByText(/Could not load the machine \(HTTP 503: history unavailable\)/))
      .toBeInTheDocument()
    fireEvent.click(within(section(/^Machine Historical/)).getByRole('button', { name: 'Retry' }))
    expect(await screen.findByText('MetroPT-3 air compressor')).toBeInTheDocument()
  })

  it('shows only the unknown-machine message on a 404, the id as text', async () => {
    const id = '<b>nope</b>'
    stubApi({ [`/api/machines/${encodeURIComponent(id)}`]: json({ detail: `unknown machine: ${id}` }, 404) })
    render(<MachineMonitoring machineId={id} />, { wrapper: MemoryRouter })
    expect(
      await screen.findByRole('heading', { name: 'Unknown machine: <b>nope</b>' }),
    ).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Back to the Overview' })).toHaveAttribute('href', '/')
    expect(screen.queryByRole('region', { name: /Reading history/ })).not.toBeInTheDocument()
    expect(document.querySelector('b')).toBeNull()
  })
})

describe('Machine Monitoring: operating state', () => {
  it('shows the compressor state and moves it with a reading delta', async () => {
    renderPage()
    const live = await screen.findByRole('region', { name: /Machine status/ })
    expect(await within(live).findByText(/Off or offloaded \(no air intake\) \(COMP = 1\)/))
      .toBeInTheDocument()
    act(() => FakeEventSource.latest().emit('reading', delta(73307)))
    expect(within(live).getByText(/Under load \(air intake open\) \(COMP = 0\)/)).toBeInTheDocument()
    expect(within(live).getByRole('row', { name: 'TP2 5.500' })).toBeInTheDocument()
    expect(within(live).getByText('73,307')).toBeInTheDocument()
  })

  it('ignores a delta for another machine and refetches on open', async () => {
    const fetchMock = renderPage()
    const live = await screen.findByRole('region', { name: /Machine status/ })
    await within(live).findByText('73,306')
    act(() => FakeEventSource.latest().emit('reading', delta(99999, { machine_id: 'OTHER' })))
    expect(within(live).getByText('73,306')).toBeInTheDocument()
    await act(async () => FakeEventSource.latest().open())
    expect(screen.getByRole('status')).toHaveTextContent('Live stream connected')
    expect(calls(fetchMock, STATUS_URL)).toHaveLength(2)
    expect(FakeEventSource.instances).toHaveLength(1)
  })
})

describe('Machine Monitoring: reading history', () => {
  it('builds the columns from the sensors and pages with next_cursor', async () => {
    let n = 0
    const fetchMock = renderPage({
      [READINGS_URL]: () =>
        json(
          ++n === 1
            ? readingsPage(['2020-04-01T00:00:20Z', '2020-04-01T00:00:10Z'], '2020-04-01T00:00:10Z')
            : readingsPage(['2020-04-01T00:00:00Z']),
        ),
    })
    const history = await screen.findByRole('region', { name: /Reading history/ })
    const table = await within(history).findByRole('table', { name: 'Stored readings, newest first' })
    expect(within(table).getAllByRole('columnheader').map((h) => h.textContent)).toEqual([
      'Reading time (UTC)',
      'TP2',
      'COMP',
    ])
    expect(within(table).getAllByRole('row')).toHaveLength(3)
    fireEvent.click(within(history).getByRole('button', { name: 'Load older readings' }))
    expect(await within(table).findByText('2020-04-01T00:00:00Z')).toBeInTheDocument()
    expect(within(table).getAllByRole('row')).toHaveLength(4)
    expect(within(history).queryByRole('button', { name: /Load older/ })).not.toBeInTheDocument()
    expect(calls(fetchMock, READINGS_URL)[1][0]).toContain('cursor=2020-04-01T00%3A00%3A10Z')
    act(() => FakeEventSource.latest().emit('reading', delta(73307)))
    expect(within(table).getAllByRole('row')).toHaveLength(4)
  })

  it('shows the empty state', async () => {
    renderPage({ [READINGS_URL]: json(readingsPage([])) })
    const history = await screen.findByRole('region', { name: /Reading history/ })
    expect(await within(history).findByText(/No readings yet/)).toBeInTheDocument()
  })

  it('shows a first-page error with Retry', async () => {
    let n = 0
    renderPage({
      [READINGS_URL]: () =>
        ++n === 1
          ? json({ detail: 'history unavailable' }, 503)
          : json(readingsPage(['2020-04-01T00:00:10Z'])),
    })
    const history = await screen.findByRole('region', { name: /Reading history/ })
    fireEvent.click(await within(history).findByRole('button', { name: 'Retry' }))
    expect(await within(history).findByText('2020-04-01T00:00:10Z')).toBeInTheDocument()
  })

  it('keeps the rows when loading older readings fails', async () => {
    let n = 0
    renderPage({
      [READINGS_URL]: () =>
        ++n === 2
          ? json({ detail: 'history unavailable' }, 503)
          : json(readingsPage([n === 1 ? '2020-04-01T00:00:10Z' : '2020-04-01T00:00:00Z'], n === 1 ? '2020-04-01T00:00:10Z' : null)),
    })
    const history = await screen.findByRole('region', { name: /Reading history/ })
    fireEvent.click(await within(history).findByRole('button', { name: 'Load older readings' }))
    expect(await within(history).findByRole('alert')).toHaveTextContent(
      'Could not load older readings (HTTP 503: history unavailable)',
    )
    expect(within(history).getByText('2020-04-01T00:00:10Z')).toBeInTheDocument()
    fireEvent.click(within(history).getByRole('button', { name: 'Retry' }))
    expect(await within(history).findByText('2020-04-01T00:00:00Z')).toBeInTheDocument()
    expect(within(history).queryByRole('alert')).not.toBeInTheDocument()
  })
})

describe('Machine Monitoring: health indicators', () => {
  it('shows the live and marts facts', async () => {
    renderPage()
    const health = await screen.findByRole('region', { name: 'Health indicators' })
    expect(await within(health).findByText('(a reading arrived in the last 60 s)')).toBeInTheDocument()
    expect(within(health).getByText('12')).toBeInTheDocument()
    expect(
      await within(health).findByText('2 days overlap one; latest 2020-04-19'),
    ).toBeInTheDocument()
    expect(within(health).getByText('902 s on 2020-04-19')).toBeInTheDocument()
  })

  it('names a single failure-window day in the singular', async () => {
    renderPage({
      [TRENDS_URL]: json({ ...TRENDS, items: [trendDay('2020-04-18', { in_failure_window: true })] }),
    })
    const health = await screen.findByRole('region', { name: 'Health indicators' })
    expect(
      await within(health).findByText('1 day overlaps one; latest 2020-04-18'),
    ).toBeInTheDocument()
  })

  it('adds 1 per anomaly of this machine and never lowers the count on a refetch', async () => {
    let n = 0
    renderPage({ [STATUS_URL]: () => json(++n === 1 ? STATUS : { ...STATUS, anomaly_count: 11 }) })
    const health = await screen.findByRole('region', { name: 'Health indicators' })
    await within(health).findByText('12')
    act(() => FakeEventSource.latest().emit('anomaly', anomalyEvent('mp3-z', 13)))
    act(() => FakeEventSource.latest().emit('anomaly', anomalyEvent('mp3-o', 5, { machine_id: 'OTHER' })))
    expect(within(health).getByText('13')).toBeInTheDocument()
    await act(async () => FakeEventSource.latest().open())
    expect(within(health).getByText('13')).toBeInTheDocument()
  })

  it('shows the not-built state and no failure window', async () => {
    renderPage({ [TRENDS_URL]: json({ detail: 'analytics not built; run the ELT chain' }, 503) })
    const health = await screen.findByRole('region', { name: 'Health indicators' })
    expect(await within(health).findByText(/analytics are not built yet/)).toBeInTheDocument()
  })

  it('shows a marts error with Retry, then no documented failure window', async () => {
    let n = 0
    renderPage({
      [TRENDS_URL]: () =>
        ++n === 1
          ? json({ detail: 'analytics unavailable' }, 503)
          : json({ ...TRENDS, items: [trendDay('2020-04-17')] }),
    })
    const health = await screen.findByRole('region', { name: 'Health indicators' })
    fireEvent.click(await within(health).findByRole('button', { name: 'Retry' }))
    expect(await within(health).findByText('no documented failure window')).toBeInTheDocument()
  })
})
