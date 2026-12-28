import { describe, expect, it } from 'vitest'
import { monthStarts, niceTicks, runs } from './chartScale'

describe('runs', () => {
  it('connects only consecutive calendar days and skips missing values', () => {
    const points = [
      { date: '2020-02-01', value: 1 },
      { date: '2020-02-02', value: 2 },
      { date: '2020-02-05', value: 3 }, // a gap: a new run of one (a dot)
      { date: '2020-02-06', value: null }, // missing: ends the run
      { date: '2020-02-07', value: 4 },
      { date: '2020-02-08', value: 5 },
    ]
    expect(runs(points).map((r) => r.map((p) => p.date.slice(8)))).toEqual([
      ['01', '02'],
      ['05'],
      ['07', '08'],
    ])
  })

  it('handles month and year boundaries in UTC', () => {
    const points = [
      { date: '2020-02-29', value: 1 },
      { date: '2020-03-01', value: 2 },
      { date: '2020-12-31', value: 3 },
      { date: '2021-01-01', value: 4 },
    ]
    expect(runs(points)).toHaveLength(2)
  })
})

describe('niceTicks', () => {
  it('covers the range with round steps', () => {
    expect(niceTicks(51.6, 72.3)).toEqual([50, 60, 70, 80])
    expect(niceTicks(0, 37)).toEqual([0, 10, 20, 30, 40])
  })

  it('pads a flat range', () => {
    const ticks = niceTicks(8, 8)
    expect(ticks[0]).toBeLessThan(8)
    expect(ticks[ticks.length - 1]).toBeGreaterThan(8)
  })
})

describe('monthStarts', () => {
  it('lists the month starts inside the range', () => {
    expect(monthStarts('2020-02-01', '2020-06-05')).toEqual([
      '2020-02-01',
      '2020-03-01',
      '2020-04-01',
      '2020-05-01',
      '2020-06-01',
    ])
    expect(monthStarts('2020-02-10', '2020-02-20')).toEqual([])
  })
})
