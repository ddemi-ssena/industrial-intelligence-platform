import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  fetchAnomalies,
  fromEvent,
  isRegistryNotConfigured,
  mergeAnomalies,
} from './anomalyApi'
import { HttpError } from './liveApi'
import { anomalyEvent, anomalyRecord } from './test/data'
import { json } from './test/fakes'

afterEach(() => {
  vi.unstubAllGlobals()
})

const ids = (items: { anomaly_id: string }[]) => items.map((a) => a.anomaly_id)

describe('mergeAnomalies', () => {
  it('adds a newer page above older rows without dropping them', () => {
    const older = [anomalyRecord('b', '2020-06-02T00:00:00Z'), anomalyRecord('a', '2020-06-01T00:00:00Z')]
    const page = [anomalyRecord('c', '2020-06-03T00:00:00Z'), anomalyRecord('b', '2020-06-02T00:00:00Z')]
    expect(ids(mergeAnomalies(older, page))).toEqual(['anomaly:c', 'anomaly:b', 'anomaly:a'])
  })

  it('keeps one copy of a duplicate, the incoming one', () => {
    const merged = mergeAnomalies(
      [anomalyRecord('a', '2020-06-01T00:00:00Z', { score: 0.1 })],
      [anomalyRecord('a', '2020-06-01T00:00:00Z', { score: 0.9 })],
    )
    expect(merged).toHaveLength(1)
    expect(merged[0].score).toBe(0.9)
  })

  it('orders equal reading times by anomaly_id, descending', () => {
    const t = '2020-06-01T00:00:00Z'
    expect(
      ids(mergeAnomalies([anomalyRecord('x', t)], [anomalyRecord('y', t), anomalyRecord('w', t)])),
    ).toEqual(['anomaly:y', 'anomaly:x', 'anomaly:w'])
  })
})

describe('fromEvent', () => {
  it('maps a live event to a record with its sensor_data as sensors', () => {
    const record = fromEvent(anomalyEvent('mp3-z', 5, { sensor_data: { TP2: 9.5 } }))
    expect(record).toEqual({
      anomaly_id: 'anomaly:mp3-z',
      event_id: 'mp3-z',
      machine_id: 'METROPT_COMPRESSOR_01',
      timestamp: '2020-06-05T10:00:00Z',
      score: 0.7312,
      model_name: 'iip_anomaly_detector',
      model_version: '1',
      sensors: { TP2: 9.5 },
    })
  })
})

describe('fetchAnomalies', () => {
  it('asks for 50 newest first and encodes the opaque cursor', async () => {
    const fetchMock = vi.fn(() => Promise.resolve(json({ items: [], next_cursor: null })))
    vi.stubGlobal('fetch', fetchMock)
    await fetchAnomalies()
    await fetchAnomalies('MjAy+/=')
    expect(fetchMock.mock.calls.map((c: unknown[]) => c[0])).toEqual([
      '/api/anomalies?order=desc&limit=50',
      '/api/anomalies?order=desc&limit=50&cursor=MjAy%2B%2F%3D',
    ])
  })
})

describe('isRegistryNotConfigured', () => {
  it('tells the not-configured 503 from the unavailable one', () => {
    const notConfigured = new HttpError(503, 'model registry not configured; set MLFLOW_TRACKING_URI', null)
    expect(isRegistryNotConfigured(notConfigured)).toBe(true)
    expect(isRegistryNotConfigured(new HttpError(503, 'model registry unavailable', null))).toBe(false)
    expect(isRegistryNotConfigured(new Error('boom'))).toBe(false)
  })
})
