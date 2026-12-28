import { describe, expect, it } from 'vitest'
import { applyDelta, mergeFetched } from './liveApi'
import { delta, STATUS } from './test/data'

describe('applyDelta', () => {
  it('keeps the reading when the delta is not newer and ignores other machines', () => {
    const older = delta(9, { newer: false })
    const next = applyDelta(STATUS, older, 'now')
    expect(next.total_events).toBe(9)
    expect(next.latest_reading).toBe(STATUS.latest_reading)
    expect(applyDelta(STATUS, { ...older, machine_id: 'OTHER' }, 'now')).toBe(STATUS)
  })
})

describe('mergeFetched', () => {
  it('takes the fetched status unless the current counter is higher (F-19)', () => {
    const fetched = { ...STATUS, last_update: 'later' }
    expect(mergeFetched(null, fetched)).toBe(fetched)
    expect(mergeFetched({ ...STATUS, total_events: 1 }, fetched)).toBe(fetched)
    const ahead = applyDelta(STATUS, delta(73310), 'now')
    expect(mergeFetched(ahead, fetched)).toEqual({
      ...fetched,
      total_events: 73310,
      latest_reading: ahead.latest_reading,
    })
  })
})
