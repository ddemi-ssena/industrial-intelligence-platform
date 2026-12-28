import { act, render } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { anomalyEvent } from './test/data'
import { FakeEventSource, stubApi } from './test/fakes'
import { type StreamHandlers, useLiveStream } from './useLiveStream'

function Probe(props: StreamHandlers) {
  useLiveStream(props)
  return null
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('useLiveStream', () => {
  it('hands anomaly events to onAnomaly and drops malformed ones', () => {
    stubApi({})
    const onAnomaly = vi.fn()
    render(<Probe onAnomaly={onAnomaly} />)
    const event = anomalyEvent('mp3-x', 5)
    act(() => FakeEventSource.latest().emit('anomaly', event))
    act(() => FakeEventSource.latest().emit('anomaly', 'nope'))
    expect(onAnomaly).toHaveBeenCalledTimes(1)
    expect(onAnomaly).toHaveBeenCalledWith(event)
  })

  it('calls the latest handlers without reopening the stream', () => {
    stubApi({})
    const first = vi.fn()
    const second = vi.fn()
    const { rerender } = render(<Probe onOpen={first} />)
    rerender(<Probe onOpen={second} />)
    act(() => FakeEventSource.latest().open())
    expect(first).not.toHaveBeenCalled()
    expect(second).toHaveBeenCalledTimes(1)
    expect(FakeEventSource.instances).toHaveLength(1)
  })

  it('closes the stream on unmount', () => {
    stubApi({})
    const { unmount } = render(<Probe />)
    unmount()
    expect(FakeEventSource.latest().closed).toBe(true)
  })
})
