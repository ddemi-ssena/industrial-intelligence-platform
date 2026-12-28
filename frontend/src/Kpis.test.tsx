import { act, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import Overview from './Overview'
import { mergeSummary, type Summary } from './overviewApi'
import { anomalyEvent, delta, MACHINE } from './test/data'
import { FakeEventSource, json, stubApi } from './test/fakes'

const SUMMARY: Summary = {
  live: {
    total_events: 74909,
    anomaly_count: 1298,
    last_update: '2026-12-25T14:18:50.192Z',
    machines: [{ machine_id: MACHINE, status: 'offline' }],
  },
  history: {
    reading_count: 74909,
    anomaly_count: 1290,
    failure_event_count: 4,
    day_count: 19,
    first_reading: '2020-02-01T00:00:00Z',
    last_reading: '2020-06-05T13:59:58Z',
    updated_at: '2026-12-25T15:44:37Z',
  },
  errors: {},
}

const MACHINES = {
  items: [{ machine_id: MACHINE, name: 'MetroPT-3 air compressor', source: 'metropt3', simulated: false }],
}

const live = () => screen.getByRole('heading', { name: /^Live/ }).parentElement as HTMLElement
const history = () =>
  screen.getByRole('heading', { name: /^Historical/ }).parentElement as HTMLElement

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('Overview: key figures', () => {
  it('shows loading, then the live and historical figures with their badges', async () => {
    stubApi({ '/api/dashboard/summary': json(SUMMARY), '/api/machines': json(MACHINES) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(screen.getByText('Loading key figures…')).toBeInTheDocument()
    await screen.findByRole('heading', { name: /^Live/ })
    expect(within(live()).getByText('Live', { selector: '.badge' })).toBeInTheDocument()
    expect(within(live()).getByText('1,298')).toBeInTheDocument()
    expect(within(live()).getByText('74,909')).toBeInTheDocument()
    expect(
      await within(live()).findByRole('link', { name: 'MetroPT-3 air compressor' }),
    ).toHaveAttribute('href', `/machines/${MACHINE}`)
    expect(within(live()).queryByText('Simulated')).not.toBeInTheDocument()
    expect(within(history()).getByText('Historical', { selector: '.badge' })).toBeInTheDocument()
    expect(within(history()).getByText('1,290')).toBeInTheDocument()
    expect(within(history()).getByText(/Marts updated 2026-12-25T15:44:37Z/)).toBeInTheDocument()
    expect(
      within(history()).getByText('2020-02-01T00:00:00Z – 2020-06-05T13:59:58Z'),
    ).toBeInTheDocument()
  })

  it('moves the live figures with reading deltas and anomaly events', async () => {
    stubApi({ '/api/dashboard/summary': json(SUMMARY), '/api/machines': json(MACHINES) })
    render(<Overview />, { wrapper: MemoryRouter })
    await screen.findByRole('heading', { name: /^Live/ })
    act(() => FakeEventSource.latest().emit('reading', delta(74910)))
    act(() => FakeEventSource.latest().emit('anomaly', anomalyEvent('mp3-z', 1299)))
    act(() => FakeEventSource.latest().emit('anomaly', anomalyEvent('mp3-y', 1300)))
    expect(within(live()).getByText('74,910')).toBeInTheDocument()
    expect(within(live()).getByText('1,300')).toBeInTheDocument()
    expect(within(live()).getByText('online')).toBeInTheDocument()
    expect(within(history()).getByText('1,290')).toBeInTheDocument() // marts do not move
  })

  it('labels a simulated machine', async () => {
    const simulated = { ...SUMMARY, live: { ...SUMMARY.live!, machines: [{ machine_id: 'SIM_02', status: 'online' as const }] } }
    stubApi({
      '/api/dashboard/summary': json(simulated),
      '/api/machines': json({ items: [{ machine_id: 'SIM_02', name: 'Sim', source: 'sim', simulated: true }] }),
    })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByText('Simulated')).toBeInTheDocument()
  })

  it('shows the machine id when the registry fetch fails', async () => {
    stubApi({ '/api/dashboard/summary': json(SUMMARY), '/api/machines': json({ detail: 'x' }, 500) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByRole('link', { name: MACHINE })).toHaveAttribute(
      'href',
      `/machines/${MACHINE}`,
    )
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it.each([
    ['live', { live: null, errors: { live: 'live state unavailable' } }, /Live figures unavailable \(live state unavailable\)/, /^Historical/],
    ['history', { history: null, errors: { history: 'analytics not built; run the ELT chain' } }, /Historical figures unavailable \(analytics not built/, /^Live/],
  ])('shows a missing %s part and keeps the other', async (_name, part, message, kept) => {
    stubApi({ '/api/dashboard/summary': json({ ...SUMMARY, ...part }) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByText(message)).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: kept })).toBeInTheDocument()
  })

  it('shows an alert with Retry when both parts are missing', async () => {
    let calls = 0
    const down = {
      live: null,
      history: null,
      errors: { live: 'live state unavailable', history: 'analytics unavailable' },
    }
    stubApi({
      '/api/dashboard/summary': () => (++calls === 1 ? json(down, 503) : json(SUMMARY)),
    })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'Could not load the key figures (live state unavailable; analytics unavailable).',
    )
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('heading', { name: /^Live/ })).toBeInTheDocument()
  })

  it('shows an alert on a network error', async () => {
    stubApi({ '/api/dashboard/summary': () => Promise.reject(new TypeError('Failed to fetch')) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByRole('alert')).toHaveTextContent('Failed to fetch')
  })
})

describe('mergeSummary', () => {
  it('keeps live counters that deltas moved past (F-19)', () => {
    const ahead = { ...SUMMARY, live: { ...SUMMARY.live!, total_events: 80000, anomaly_count: 1300 } }
    const merged = mergeSummary(ahead, SUMMARY)
    expect(merged.live?.total_events).toBe(80000)
    expect(merged.live?.anomaly_count).toBe(1300)
    expect(merged.history).toBe(SUMMARY.history)
    expect(mergeSummary(null, SUMMARY)).toBe(SUMMARY)
  })
})
