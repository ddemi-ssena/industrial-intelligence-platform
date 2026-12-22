import { act, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import LiveStatus from './LiveStatus'
import { applyDelta, type MachineStatus } from './liveApi'

class FakeEventSource {
  static CONNECTING = 0
  static OPEN = 1
  static CLOSED = 2
  static instances: FakeEventSource[] = []
  readyState = FakeEventSource.CONNECTING
  onopen: (() => void) | null = null
  onerror: (() => void) | null = null
  listeners = new Map<string, (event: MessageEvent<string>) => void>()
  closed = false

  url: string

  constructor(url: string) {
    this.url = url
    FakeEventSource.instances.push(this)
  }

  addEventListener(type: string, listener: (event: MessageEvent<string>) => void) {
    this.listeners.set(type, listener)
  }

  close() {
    this.closed = true
    this.readyState = FakeEventSource.CLOSED
  }

  open() {
    this.readyState = FakeEventSource.OPEN
    this.onopen?.()
  }

  fail(readyState = FakeEventSource.CONNECTING) {
    this.readyState = readyState
    this.onerror?.()
  }

  emit(data: unknown) {
    this.listeners.get('reading')?.(new MessageEvent('reading', { data: JSON.stringify(data) }))
  }
}

const READY: MachineStatus = {
  machine_id: 'METROPT_COMPRESSOR_01',
  status: 'online',
  total_events: 73306,
  last_update: '2026-12-21T10:43:24.123Z',
  latest_reading: {
    event_id: 'mp3-a',
    timestamp: '2020-04-01T00:00:10Z',
    processing_version: '1',
    sensors: { TP2: -0.012, COMP: 1 },
  },
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

let fetchMock: ReturnType<typeof vi.fn>

beforeEach(() => {
  FakeEventSource.instances = []
  fetchMock = vi.fn()
  vi.stubGlobal('fetch', fetchMock)
  vi.stubGlobal('EventSource', FakeEventSource)
})

afterEach(() => {
  vi.unstubAllGlobals()
})

const stream = () => FakeEventSource.instances[FakeEventSource.instances.length - 1]

describe('LiveStatus', () => {
  it('shows loading, then the values, and labels the data as a replay', async () => {
    fetchMock.mockResolvedValue(json(READY))
    render(<LiveStatus />)
    expect(screen.getByText('Loading status…')).toBeInTheDocument()
    expect(await screen.findByText('73,306')).toBeInTheDocument()
    expect(screen.getByText('online')).toBeInTheDocument()
    expect(screen.getByText('2020-04-01T00:00:10Z')).toBeInTheDocument()
    expect(screen.getByRole('row', { name: 'TP2 -0.012' })).toBeInTheDocument()
    expect(screen.getByRole('row', { name: 'COMP 1' })).toBeInTheDocument()
    expect(screen.getByText(/Replay of the MetroPT-3 dataset/)).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith('/api/machines/METROPT_COMPRESSOR_01/status')
    expect(stream().url).toBe('/api/stream')
  })

  it('shows the empty state when there is no reading yet', async () => {
    fetchMock.mockResolvedValue(
      json({ ...READY, status: 'offline', total_events: 0, last_update: null, latest_reading: null }),
    )
    render(<LiveStatus />)
    expect(await screen.findByText(/No readings yet/)).toBeInTheDocument()
    expect(screen.getByText('offline')).toBeInTheDocument()
  })

  it('shows a fetch error with a Retry button that loads again', async () => {
    fetchMock
      .mockResolvedValueOnce(json({ detail: 'live state unavailable' }, 503))
      .mockResolvedValue(json(READY))
    render(<LiveStatus />)
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('HTTP 503: live state unavailable')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByText('73,306')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('applies a live delta from the stream and refetches when it connects', async () => {
    fetchMock.mockResolvedValue(json(READY))
    render(<LiveStatus />)
    await screen.findByText('73,306')
    await act(async () => stream().open())
    expect(screen.getByRole('status')).toHaveTextContent('Live stream connected')
    expect(fetchMock).toHaveBeenCalledTimes(2)
    act(() =>
      stream().emit({
        total_events: 73307,
        newer: true,
        event_id: 'mp3-b',
        machine_id: 'METROPT_COMPRESSOR_01',
        timestamp: '2020-04-01T00:00:20Z',
        sensors: { TP2: 5.5, COMP: 0 },
      }),
    )
    expect(screen.getByText('73,307')).toBeInTheDocument()
    expect(screen.getByText('2020-04-01T00:00:20Z')).toBeInTheDocument()
    expect(screen.getByRole('row', { name: 'TP2 5.500' })).toBeInTheDocument()
  })

  it('shows reconnecting when the stream errors, and opens a new stream once it is closed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      fetchMock.mockResolvedValue(json(READY))
      render(<LiveStatus />)
      await screen.findByText('73,306')
      act(() => stream().fail())
      expect(screen.getByRole('status')).toHaveTextContent('reconnecting')
      expect(FakeEventSource.instances).toHaveLength(1)
      act(() => stream().fail(FakeEventSource.CLOSED))
      await act(async () => vi.advanceTimersByTime(5_000))
      expect(FakeEventSource.instances).toHaveLength(2)
    } finally {
      vi.useRealTimers()
    }
  })
})

describe('applyDelta', () => {
  it('keeps the reading when the delta is not newer and ignores other machines', () => {
    const delta = {
      total_events: 9,
      newer: false,
      event_id: 'x',
      machine_id: 'METROPT_COMPRESSOR_01',
      timestamp: '2020-01-01T00:00:00Z',
      sensors: {},
    }
    const next = applyDelta(READY, delta, 'now')
    expect(next.total_events).toBe(9)
    expect(next.latest_reading).toBe(READY.latest_reading)
    expect(applyDelta(READY, { ...delta, machine_id: 'OTHER' }, 'now')).toBe(READY)
  })
})
