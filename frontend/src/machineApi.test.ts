import { afterEach, describe, expect, it, vi } from 'vitest'
import { fetchStatus } from './liveApi'
import {
  compressorState,
  failureSummary,
  fetchMachine,
  fetchReadings,
  latestGap,
} from './machineApi'
import { trendDay } from './test/data'
import { json } from './test/fakes'

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('compressorState', () => {
  it('maps COMP to the documented state', () => {
    expect(compressorState({ COMP: 0 })).toBe('Under load (air intake open)')
    expect(compressorState({ COMP: 1 })).toBe('Off or offloaded (no air intake)')
    expect(compressorState({ TP2: 1 })).toBeNull()
  })
})

describe('failureSummary', () => {
  it('counts the failure days and names the latest', () => {
    expect(failureSummary([trendDay('2020-04-01')])).toEqual({ count: 0, latest: null })
    expect(
      failureSummary([trendDay('2020-04-01'), trendDay('2020-04-18', { in_failure_window: true })]),
    ).toEqual({ count: 1, latest: '2020-04-18' })
    expect(
      failureSummary([
        trendDay('2020-04-18', { in_failure_window: true }),
        trendDay('2020-04-19', { in_failure_window: true }),
        trendDay('2020-04-25'),
      ]),
    ).toEqual({ count: 2, latest: '2020-04-19' })
  })
})

describe('latestGap', () => {
  it('reads the longest gap of the latest day', () => {
    expect(latestGap([])).toBeNull()
    expect(latestGap([trendDay('2020-04-01', { max_gap_seconds: null })])).toBeNull()
    expect(
      latestGap([trendDay('2020-04-01', { max_gap_seconds: 5 }), trendDay('2020-04-02', { max_gap_seconds: 902 })]),
    ).toEqual({ date: '2020-04-02', seconds: 902 })
  })
})

describe('URLs', () => {
  it('encodes the machine id and the cursor', async () => {
    const fetchMock = vi.fn(() => Promise.resolve(json({})))
    vi.stubGlobal('fetch', fetchMock)
    await fetchMachine('a/b?c')
    await fetchStatus('a/b?c')
    await fetchReadings('a/b', '2020-06-05T09:43:30Z')
    await fetchReadings('a')
    expect(fetchMock.mock.calls.map((c: unknown[]) => c[0])).toEqual([
      '/api/machines/a%2Fb%3Fc',
      '/api/machines/a%2Fb%3Fc/status',
      '/api/machines/a%2Fb/readings?order=desc&limit=50&cursor=2020-06-05T09%3A43%3A30Z',
      '/api/machines/a/readings?order=desc&limit=50',
    ])
  })
})
