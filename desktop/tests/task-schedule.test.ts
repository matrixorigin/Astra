import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import {
  ScheduleValidationError,
  coalesceMissedOccurrences,
  countMissedOccurrences,
  describeSchedule,
  latestOccurrence,
  nextRunAfter,
  summarizeMissedOccurrences,
  validateSchedule,
} from '../src/main/task-schedule'
import type { ScheduledTaskSchedule } from '@shared/types'

const originalTimeZone = process.env.TZ

beforeAll(() => {
  process.env.TZ = 'America/New_York'
})

afterAll(() => {
  if (originalTimeZone === undefined) delete process.env.TZ
  else process.env.TZ = originalTimeZone
})

describe('schedule validation', () => {
  it.each([
    null,
    [],
    {},
    { kind: 'cron', time: '09:00' },
    { kind: 'daily', time: '9:00' },
    { kind: 'daily', time: '24:00' },
    { kind: 'daily', time: '09:60' },
    { kind: 'weekly', dayOfWeek: -1, time: '09:00' },
    { kind: 'weekly', dayOfWeek: 7, time: '09:00' },
    { kind: 'weekly', dayOfWeek: 1.5, time: '09:00' },
    { kind: 'interval', everyMinutes: 0, anchorAt: '2026-01-01T00:00:00Z' },
    { kind: 'interval', everyMinutes: 1.5, anchorAt: '2026-01-01T00:00:00Z' },
    { kind: 'interval', everyMinutes: 5, anchorAt: 'not-a-date' },
    { kind: 'interval', everyMinutes: 5, anchorAt: '2026-01-01' },
    { kind: 'interval', everyMinutes: 5, anchorAt: '2026-01-01T09:00:00' },
  ])('rejects malformed schedule %#', (schedule) => {
    expect(validateSchedule(schedule)).not.toBeNull()
  })

  it('accepts boundary times, Sunday/Saturday, and ISO anchors', () => {
    expect(validateSchedule({ kind: 'daily', time: '00:00' })).toBeNull()
    expect(validateSchedule({ kind: 'daily', time: '23:59' })).toBeNull()
    expect(validateSchedule({ kind: 'weekly', dayOfWeek: 0, time: '12:00' })).toBeNull()
    expect(validateSchedule({ kind: 'weekly', dayOfWeek: 6, time: '12:00' })).toBeNull()
    expect(validateSchedule({ kind: 'interval', everyMinutes: 1, anchorAt: '2026-01-01T00:00:00.000Z' })).toBeNull()
  })

  it('throws a typed validation error for invalid dates', () => {
    expect(() => nextRunAfter({ kind: 'daily', time: '09:00' }, 'bad')).toThrow(ScheduleValidationError)
  })
})

describe('local wall-clock occurrences', () => {
  it('always advances strictly into the future', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'daily', time: '09:30' }
    expect(nextRunAfter(schedule, '2026-01-01T09:30:00')).toBe('2026-01-02T14:30:00.000Z')
    expect(nextRunAfter(schedule, '2026-01-01T09:29:59.999')).toBe('2026-01-01T14:30:00.000Z')
    expect(nextRunAfter(schedule, '2026-01-01T09:30:00.001')).toBe('2026-01-02T14:30:00.000Z')
  })

  it('keeps daily wall time across a spring-forward DST change', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'daily', time: '09:30' }
    expect(nextRunAfter(schedule, '2026-03-07T15:00:00')).toBe('2026-03-08T13:30:00.000Z')
    expect(nextRunAfter(schedule, '2026-03-08T13:00:00Z')).toBe('2026-03-08T13:30:00.000Z')
  })

  it('skips a nonexistent wall-clock slot instead of normalizing it', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'daily', time: '02:30' }
    expect(nextRunAfter(schedule, '2026-03-07T12:00:00')).toBe('2026-03-09T06:30:00.000Z')
    expect(latestOccurrence(schedule, '2026-03-08T23:59:59')).toBe('2026-03-07T07:30:00.000Z')
  })

  it('returns the second occurrence of an ambiguous fall-back wall time', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'daily', time: '01:30' }
    expect(nextRunAfter(schedule, '2026-10-31T12:00:00')).toBe('2026-11-01T05:30:00.000Z')
    expect(nextRunAfter(schedule, '2026-11-01T05:30:00Z')).toBe('2026-11-01T06:30:00.000Z')
    expect(nextRunAfter(schedule, '2026-11-01T05:45:00Z')).toBe('2026-11-01T06:30:00.000Z')
    expect(latestOccurrence(schedule, '2026-11-01T06:00:00Z')).toBe('2026-11-01T05:30:00.000Z')
    expect(latestOccurrence(schedule, '2026-11-01T06:30:00Z')).toBe('2026-11-01T06:30:00.000Z')
  })

  it('calculates weekly occurrences using local Sunday=0', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'weekly', dayOfWeek: 1, time: '08:00' }
    expect(nextRunAfter(schedule, '2026-01-05T13:00:00')).toBe('2026-01-12T13:00:00.000Z')
    expect(nextRunAfter(schedule, '2026-01-04T12:00:00')).toBe('2026-01-05T13:00:00.000Z')
    expect(latestOccurrence(schedule, '2026-01-05T13:00:00')).toBe('2026-01-05T13:00:00.000Z')
    expect(latestOccurrence(schedule, '2026-01-04T07:00:00')).toBe('2025-12-29T13:00:00.000Z')
  })

  it('preserves local midnight across leap-day and year boundaries', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'daily', time: '00:00' }
    expect(nextRunAfter(schedule, '2028-02-28T05:00:00Z')).toBe('2028-02-29T05:00:00.000Z')
    expect(nextRunAfter(schedule, '2028-02-29T05:00:00Z')).toBe('2028-03-01T05:00:00.000Z')
    expect(nextRunAfter(schedule, '2026-12-31T05:00:00Z')).toBe('2027-01-01T05:00:00.000Z')
  })
})

describe('anchored intervals', () => {
  const schedule: ScheduledTaskSchedule = {
    kind: 'interval',
    everyMinutes: 15,
    anchorAt: '2026-01-01T10:00:00.000Z',
  }

  it('uses the anchor before it and never drifts after irregular ticks', () => {
    expect(nextRunAfter(schedule, '2026-01-01T09:00:00Z')).toBe('2026-01-01T10:00:00.000Z')
    expect(nextRunAfter(schedule, '2026-01-01T10:00:00Z')).toBe('2026-01-01T10:15:00.000Z')
    expect(nextRunAfter(schedule, '2026-01-01T10:16:02Z')).toBe('2026-01-01T10:30:00.000Z')
    expect(nextRunAfter(schedule, '2026-01-02T23:59:59Z')).toBe('2026-01-03T00:00:00.000Z')
  })

  it('finds the latest occurrence and counts without materializing histories', () => {
    expect(latestOccurrence(schedule, '2026-01-01T09:59:59Z')).toBeUndefined()
    expect(latestOccurrence(schedule, '2026-01-01T10:15:00Z')).toBe('2026-01-01T10:15:00.000Z')
    expect(summarizeMissedOccurrences(schedule, '2026-01-01T10:00:00Z', '2026-01-01T11:00:00Z')).toEqual({
      count: 4,
      first: '2026-01-01T10:15:00.000Z',
      last: '2026-01-01T11:00:00.000Z',
    })
    expect(countMissedOccurrences(schedule, '2020-01-01T00:00:00Z', '2026-01-01T11:00:00Z')).toBe(5)
  })

  it('uses exclusive start and inclusive end boundaries', () => {
    expect(countMissedOccurrences(schedule, '2026-01-01T10:15:00Z', '2026-01-01T10:15:00Z')).toBe(0)
    expect(countMissedOccurrences(schedule, '2026-01-01T10:14:59.999Z', '2026-01-01T10:15:00Z')).toBe(1)
  })
})

describe('missed-slot summaries and coalescing', () => {
  it('counts both occurrences in a DST fold', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'daily', time: '01:30' }
    expect(summarizeMissedOccurrences(schedule, '2026-11-01T04:00:00Z', '2026-11-01T07:00:00Z')).toEqual({
      count: 2,
      first: '2026-11-01T05:30:00.000Z',
      last: '2026-11-01T06:30:00.000Z',
    })
  })

  it('summarizes weekly misses across multiple weeks', () => {
    const schedule: ScheduledTaskSchedule = { kind: 'weekly', dayOfWeek: 0, time: '09:00' }
    expect(summarizeMissedOccurrences(schedule, '2025-12-27T23:59:59.999Z', '2026-01-09T12:00:00Z')).toEqual({
      count: 2,
      first: '2025-12-28T14:00:00.000Z',
      last: '2026-01-04T14:00:00.000Z',
    })
  })

  it('runs the latest miss within 24 hours once', () => {
    expect(coalesceMissedOccurrences({
      count: 5,
      first: '2026-01-01T01:00:00.000Z',
      last: '2026-01-02T01:00:00.000Z',
    }, '2026-01-02T02:00:00.000Z')).toEqual({
      action: 'run',
      scheduledFor: '2026-01-02T01:00:00.000Z',
      missedCount: 5,
    })
  })

  it('turns older histories into one skip audit', () => {
    expect(coalesceMissedOccurrences({
      count: 100,
      first: '2025-12-01T01:00:00.000Z',
      last: '2025-12-31T01:00:00.000Z',
    }, '2026-01-02T02:00:00.000Z')).toEqual({
      action: 'skip',
      scheduledFor: '2025-12-01T01:00:00.000Z',
      missedCount: 100,
    })
    expect(coalesceMissedOccurrences({ count: 0 }, '2026-01-02T02:00:00.000Z')).toEqual({
      action: 'skip',
      missedCount: 0,
    })
  })

  it('includes the exact 24-hour catch-up boundary but excludes older slots', () => {
    const atBoundary = {
      count: 1,
      first: '2026-01-01T02:00:00.000Z',
      last: '2026-01-01T02:00:00.000Z',
    }
    expect(coalesceMissedOccurrences(atBoundary, '2026-01-02T02:00:00.000Z').action).toBe('run')
    expect(coalesceMissedOccurrences(atBoundary, '2026-01-02T02:00:00.001Z').action).toBe('skip')
  })

  it('describes every supported schedule without cron', () => {
    expect(describeSchedule({ kind: 'daily', time: '09:05' })).toBe('Every day at 09:05')
    expect(describeSchedule({ kind: 'weekly', dayOfWeek: 0, time: '09:05' })).toBe('Every Sunday at 09:05')
    expect(describeSchedule({ kind: 'interval', everyMinutes: 1, anchorAt: '2026-01-01T00:00:00Z' }))
      .toBe('Every 1 minute, anchored at 2026-01-01T00:00:00Z')
    expect(describeSchedule({ kind: 'interval', everyMinutes: 20, anchorAt: '2026-01-01T00:00:00Z' }))
      .toBe('Every 20 minutes, anchored at 2026-01-01T00:00:00Z')
  })
})
