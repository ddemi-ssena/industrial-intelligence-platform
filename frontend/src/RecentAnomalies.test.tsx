import { act, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import Overview from './Overview'
import type { Anomaly } from './overviewApi'
import { anomalyEvent, MACHINE } from './test/data'
import { FakeEventSource, json, stubApi } from './test/fakes'
import { prepend } from './useRecentAnomalies'

const URL = '/api/anomalies'

function anomaly(n: number): Anomaly {
  return {
    anomaly_id: `anomaly:mp3-${n}`,
    event_id: `mp3-${n}`,
    machine_id: MACHINE,
    timestamp: `2020-06-05T10:00:${String(n).padStart(2, '0')}Z`,
    score: 0.5 + n / 1000,
    model_name: 'iip_anomaly_detector',
    model_version: '1',
  }
}

const PAGE = { items: Array.from({ length: 10 }, (_, i) => anomaly(10 - i)), next_cursor: 'c' }
const MACHINES = {
  items: [{ machine_id: MACHINE, name: 'MetroPT-3 air compressor', source: 'metropt3', simulated: false }],
}

const table = () => screen.getByRole('table', { name: /latest \d+ anomalies/ })

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('Overview: recent anomalies', () => {
  it('lists the latest ten with time, machine name, score and model', async () => {
    const fetchMock = stubApi({ [URL]: json(PAGE), '/api/machines': json(MACHINES) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(screen.getByText('Loading anomalies…')).toBeInTheDocument()
    await screen.findByRole('table', { name: /latest 10 anomalies/ })
    expect(fetchMock).toHaveBeenCalledWith(`${URL}?limit=10`)
    const rows = within(table()).getAllByRole('row').slice(1)
    expect(rows).toHaveLength(10)
    expect(rows[0]).toHaveTextContent('2020-06-05T10:00:10Z')
    expect(rows[0]).toHaveTextContent('0.510')
    expect(rows[0]).toHaveTextContent('iip_anomaly_detector v1')
    expect(await within(rows[0]).findByText('MetroPT-3 air compressor')).toBeInTheDocument()
  })

  it('prepends a live anomaly, keeps ten, and refetches on reconnect', async () => {
    const fetchMock = stubApi({ [URL]: json(PAGE) })
    render(<Overview />, { wrapper: MemoryRouter })
    await screen.findByRole('table', { name: /latest 10 anomalies/ })
    act(() => FakeEventSource.latest().emit('anomaly', anomalyEvent('mp3-99', 1299, { score: 0.9 })))
    const rows = within(table()).getAllByRole('row').slice(1)
    expect(rows).toHaveLength(10)
    expect(rows[0]).toHaveTextContent('0.900')
    expect(within(table()).queryByText('2020-06-05T10:00:01Z')).not.toBeInTheDocument()
    await act(async () => FakeEventSource.latest().open())
    expect(fetchMock.mock.calls.filter(([url]) => url.startsWith(URL))).toHaveLength(2)
  })

  it('shows the empty state', async () => {
    stubApi({ [URL]: json({ items: [], next_cursor: null }) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByText('No anomalies recorded yet.')).toBeInTheDocument()
  })

  it('shows an error with Retry', async () => {
    let calls = 0
    stubApi({ [URL]: () => (++calls === 1 ? json({ detail: 'history unavailable' }, 503) : json(PAGE)) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByRole('alert')).toHaveTextContent('HTTP 503: history unavailable')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('table', { name: /latest 10 anomalies/ })).toBeInTheDocument()
  })
})

describe('prepend', () => {
  it('moves a repeated anomaly to the top instead of duplicating it', () => {
    const items = [anomaly(2), anomaly(1)]
    expect(prepend(items, anomaly(1)).map((a) => a.event_id)).toEqual(['mp3-1', 'mp3-2'])
    expect(prepend(items, anomaly(3), 2).map((a) => a.event_id)).toEqual(['mp3-3', 'mp3-2'])
  })
})

describe('Overview page', () => {
  it('renders every section heading at /', () => {
    stubApi({})
    render(<Overview />, { wrapper: MemoryRouter })
    for (const name of [/Key figures/, /Machine status/, /Daily trends/, /Recent anomalies/]) {
      expect(screen.getByRole('heading', { level: 2, name })).toBeInTheDocument()
    }
    expect(screen.getAllByRole('status')).toHaveLength(1)
    expect(FakeEventSource.instances).toHaveLength(1)
  })
})
