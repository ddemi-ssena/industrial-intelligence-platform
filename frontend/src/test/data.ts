// Sample API bodies shared by the tests (shapes from docs/api.md).
import type { AnomalyRecord, ModelPerformance } from '../anomalyApi'
import type { MachineStatus } from '../liveApi'
import type { MachineDetail, ReadingsPage } from '../machineApi'
import type { TrendDay } from '../overviewApi'

export const MACHINE = 'METROPT_COMPRESSOR_01'

export const STATUS: MachineStatus = {
  machine_id: MACHINE,
  status: 'online',
  total_events: 73306,
  anomaly_count: 12,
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

export const DETAIL: MachineDetail = {
  machine_id: MACHINE,
  name: 'MetroPT-3 air compressor',
  source: 'metropt3',
  simulated: false,
  sensors: { analog: ['TP2'], digital: ['COMP'] },
  first_reading: '2020-02-01T00:00:00Z',
  last_reading: '2020-09-01T03:59:50Z',
}

export function reading(timestamp: string, sensors: Record<string, number> = { TP2: 1, COMP: 0 }) {
  return { event_id: `mp3-${timestamp}`, timestamp, processing_version: '1', sensors }
}

export function readingsPage(
  timestamps: string[],
  nextCursor: string | null = null,
): ReadingsPage {
  return {
    machine_id: MACHINE,
    order: 'desc',
    limit: 50,
    items: timestamps.map((t) => reading(t)),
    next_cursor: nextCursor,
  }
}

export function trendDay(date: string, overrides: Partial<TrendDay> = {}): TrendDay {
  return {
    machine_id: MACHINE,
    date,
    reading_count: 1300,
    first_reading: `${date}T00:00:00Z`,
    last_reading: `${date}T23:59:50Z`,
    max_gap_seconds: 10,
    in_failure_window: false,
    anomaly_count: 0,
    avg_oil_temperature: 60,
    avg_motor_current: 4,
    avg_reservoirs: 8.9,
    comp_on_ratio: 0.8,
    ...overrides,
  }
}

export function anomalyRecord(
  id: string,
  timestamp: string,
  overrides: Partial<AnomalyRecord> = {},
): AnomalyRecord {
  return {
    anomaly_id: `anomaly:${id}`,
    event_id: id,
    machine_id: MACHINE,
    timestamp,
    score: 0.7312,
    model_name: 'iip_anomaly_detector',
    model_version: '1',
    sensors: { TP2: -0.012, COMP: 1 },
    ...overrides,
  }
}

export const PERFORMANCE: ModelPerformance = {
  model_name: 'iip_anomaly_detector',
  champion_version: '1',
  versions: [
    {
      version: '2',
      aliases: [],
      is_champion: false,
      status: 'READY',
      created_at: '2026-12-25T12:20:50.934Z',
      run_id: 'run-2',
      family: 'lof',
      metrics: { event_recall: 1, false_positive_rate: 0.081, threshold: null },
    },
    {
      version: '1',
      aliases: ['champion'],
      is_champion: true,
      status: 'READY',
      created_at: '2026-12-25T12:18:16.407Z',
      run_id: 'run-1',
      family: 'isolation_forest',
      metrics: { event_recall: 1, false_positive_rate: 0.00798, threshold: 0.6997 },
    },
  ],
}
