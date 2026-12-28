import { act, fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import Overview from './Overview'
import { delta, STATUS } from './test/data'
import { FakeEventSource, json, stubApi } from './test/fakes'

const STATUS_URL = '/api/machines/METROPT_COMPRESSOR_01/status'

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('Overview: live machine status', () => {
  it('shows loading, then the values, on one stream', async () => {
    const fetchMock = stubApi({ [STATUS_URL]: json(STATUS) })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(screen.getByText('Loading status…')).toBeInTheDocument()
    expect(await screen.findByText('73,306')).toBeInTheDocument()
    expect(screen.getByText('online')).toBeInTheDocument()
    expect(screen.getByRole('row', { name: 'TP2 -0.012' })).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(STATUS_URL)
    expect(FakeEventSource.instances.map((s) => s.url)).toEqual(['/api/stream'])
  })

  it('shows the empty state when there is no reading yet', async () => {
    stubApi({
      [STATUS_URL]: json({ ...STATUS, status: 'offline', total_events: 0, latest_reading: null }),
    })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByText(/No readings yet/)).toBeInTheDocument()
    expect(screen.getByText('offline')).toBeInTheDocument()
  })

  it('shows a fetch error with a Retry button that loads again', async () => {
    let calls = 0
    stubApi({
      [STATUS_URL]: () =>
        ++calls === 1 ? json({ detail: 'live state unavailable' }, 503) : json(STATUS),
    })
    render(<Overview />, { wrapper: MemoryRouter })
    expect(await screen.findByRole('alert')).toHaveTextContent('HTTP 503: live state unavailable')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByText('73,306')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('applies a live delta and refetches when the stream connects', async () => {
    const fetchMock = stubApi({ [STATUS_URL]: json(STATUS) })
    render(<Overview />, { wrapper: MemoryRouter })
    await screen.findByText('73,306')
    await act(async () => FakeEventSource.latest().open())
    expect(screen.getByRole('status')).toHaveTextContent('Live stream connected')
    expect(fetchMock.mock.calls.filter(([url]) => url === STATUS_URL)).toHaveLength(2)
    act(() => FakeEventSource.latest().emit('reading', delta(73307)))
    expect(screen.getByText('73,307')).toBeInTheDocument()
    expect(screen.getByText('2020-04-01T00:00:20Z')).toBeInTheDocument()
    expect(screen.getByRole('row', { name: 'TP2 5.500' })).toBeInTheDocument()
  })

  it('does not lower the counter when a fetch resolves after a newer delta (F-19)', async () => {
    let release: (r: Response) => void = () => {}
    let calls = 0
    stubApi({
      [STATUS_URL]: () =>
        ++calls === 1 ? json(STATUS) : new Promise<Response>((resolve) => (release = resolve)),
    })
    render(<Overview />, { wrapper: MemoryRouter })
    await screen.findByText('73,306')
    await act(async () => FakeEventSource.latest().open()) // starts the second, pending fetch
    act(() => FakeEventSource.latest().emit('reading', delta(73320)))
    await act(async () => release(json(STATUS)))
    expect(screen.getByText('73,320')).toBeInTheDocument()
    expect(screen.queryByText('73,306')).not.toBeInTheDocument()
  })

  it('ignores malformed stream data', async () => {
    stubApi({ [STATUS_URL]: json(STATUS) })
    render(<Overview />, { wrapper: MemoryRouter })
    await screen.findByText('73,306')
    act(() => FakeEventSource.latest().emit('reading', '{not json'))
    act(() => FakeEventSource.latest().emit('reading', '42'))
    expect(screen.getByText('73,306')).toBeInTheDocument()
  })

  it('shows reconnecting when the stream errors, and opens a new one once it is closed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      stubApi({ [STATUS_URL]: json(STATUS) })
      render(<Overview />, { wrapper: MemoryRouter })
      await screen.findByText('73,306')
      act(() => FakeEventSource.latest().fail())
      expect(screen.getByRole('status')).toHaveTextContent('reconnecting')
      expect(FakeEventSource.instances).toHaveLength(1)
      act(() => FakeEventSource.latest().fail(FakeEventSource.CLOSED))
      await act(async () => vi.advanceTimersByTime(5_000))
      expect(FakeEventSource.instances).toHaveLength(2)
    } finally {
      vi.useRealTimers()
    }
  })
})
