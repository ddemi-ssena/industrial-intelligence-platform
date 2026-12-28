import { afterEach, describe, expect, it, vi } from 'vitest'
import { compareFailureDays, fetchSensorStats } from './analyticsApi'
import { trendDay } from './test/data'
import { json } from './test/fakes'

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('compareFailureDays', () => {
  it('weights the means by readings and counts anomalies per 1,000 readings', () => {
    const { failure, other } = compareFailureDays([
      trendDay('2020-04-16', { reading_count: 1000, avg_oil_temperature: 50, anomaly_count: 10 }),
      trendDay('2020-04-17', { reading_count: 3000, avg_oil_temperature: 60, anomaly_count: 2 }),
      trendDay('2020-04-18', {
        reading_count: 2000,
        avg_oil_temperature: 70,
        anomaly_count: 100,
        in_failure_window: true,
      }),
    ])
    expect(other).toMatchObject({ days: 2, readings: 4000, anomaliesPer1000: 3 })
    expect(other.means.avg_oil_temperature).toBe(57.5) // not 55, the mean of the daily means
    expect(failure).toMatchObject({ days: 1, readings: 2000, anomaliesPer1000: 50 })
    expect(failure.means.avg_oil_temperature).toBe(70)
  })

  it('leaves a null measure out of the sum and the weight', () => {
    const { other } = compareFailureDays([
      trendDay('2020-04-16', { reading_count: 1000, comp_on_ratio: 0.5, avg_motor_current: null }),
      trendDay('2020-04-17', { reading_count: 3000, comp_on_ratio: null, avg_motor_current: null }),
    ])
    expect(other.means.comp_on_ratio).toBe(0.5)
    expect(other.means.avg_motor_current).toBeNull()
  })

  it('gives an empty group zeros and nulls', () => {
    const { failure } = compareFailureDays([trendDay('2020-04-16')])
    expect(failure).toMatchObject({ days: 0, readings: 0, anomaliesPer1000: null })
    expect(failure.means.avg_reservoirs).toBeNull()
    const none = compareFailureDays([])
    expect([none.failure.days, none.other.days]).toEqual([0, 0])
  })
})

describe('fetchSensorStats', () => {
  it('encodes the machine id', async () => {
    const fetchMock = vi.fn(() => Promise.resolve(json({ items: [], updated_at: '' })))
    vi.stubGlobal('fetch', fetchMock)
    await fetchSensorStats('a/b&c')
    expect(fetchMock).toHaveBeenCalledWith('/api/analytics/sensor-stats?machine_id=a%2Fb%26c')
  })
})
