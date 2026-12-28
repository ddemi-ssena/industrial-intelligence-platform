// Sample API bodies shared by the tests (shapes from docs/api.md).
import type { MachineStatus } from '../liveApi'

export const MACHINE = 'METROPT_COMPRESSOR_01'

export const STATUS: MachineStatus = {
  machine_id: MACHINE,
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

export function delta(total: number, overrides: Record<string, unknown> = {}) {
  return {
    total_events: total,
    newer: true,
    event_id: `mp3-${total}`,
    machine_id: MACHINE,
    timestamp: '2020-04-01T00:00:20Z',
    sensors: { TP2: 5.5, COMP: 0 },
    ...overrides,
  }
}

export function anomalyEvent(id: string, count: number, overrides: Record<string, unknown> = {}) {
  return {
    anomaly_count: count,
    anomaly_id: `anomaly:${id}`,
    event_id: id,
    machine_id: MACHINE,
    timestamp: '2020-06-05T10:00:00Z',
    score: 0.7312,
    model_name: 'iip_anomaly_detector',
    model_version: '1',
    sensor_data: { TP2: 1 },
    ...overrides,
  }
}
