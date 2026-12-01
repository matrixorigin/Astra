import type { ScheduledTaskSchedule } from '@shared/types'

export const SCHEDULE_POLL_INTERVAL_MS = 15_000
export const SCHEDULE_CATCH_UP_WINDOW_MS = 24 * 60 * 60 * 1000
export const SCHEDULE_APPROVAL_TIMEOUT_MS = 120_000
export const SCHEDULE_RUN_RETENTION = 30

const MINUTE_MS = 60_000
const DAY_MS = 24 * 60 * 60 * 1000
const WEEKDAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'] as const

export class ScheduleValidationError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'ScheduleValidationError'
  }
}

export interface MissedOccurrences {
  count: number
  first?: string
  last?: string
}

export interface CoalescedOccurrences {
  action: 'run' | 'skip'
  scheduledFor?: string
  missedCount: number
}

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function validTime(value: unknown): value is string {
  return typeof value === 'string' && /^(?:[01]\d|2[0-3]):[0-5]\d$/.test(value)
}

function validTimestamp(value: unknown): value is string {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}T/.test(value)) return false
  if (!/(?:Z|[+-]\d{2}:\d{2})$/.test(value)) return false
  return Number.isFinite(Date.parse(value))
}

/** Returns a user-facing validation error, or null when the schedule is valid. */
export function validateSchedule(schedule: unknown): string | null {
  if (!record(schedule)) return 'Schedule must be an object.'
  if (schedule.kind === 'daily') {
    return validTime(schedule.time) ? null : 'Daily time must use HH:mm (00:00–23:59).'
  }
  if (schedule.kind === 'weekly') {
    if (!Number.isInteger(schedule.dayOfWeek) || (schedule.dayOfWeek as number) < 0 || (schedule.dayOfWeek as number) > 6) {
      return 'Weekly dayOfWeek must be an integer from 0 (Sunday) to 6 (Saturday).'
    }
    return validTime(schedule.time) ? null : 'Weekly time must use HH:mm (00:00–23:59).'
  }
  if (schedule.kind === 'interval') {
    if (!Number.isInteger(schedule.everyMinutes) || (schedule.everyMinutes as number) <= 0) {
      return 'Interval everyMinutes must be a positive integer.'
    }
    if (!validTimestamp(schedule.anchorAt)) return 'Interval anchorAt must be a valid ISO timestamp with a time zone.'
    return null
  }
  return 'Schedule kind must be daily, weekly, or interval.'
}

export function assertValidSchedule(schedule: unknown): asserts schedule is ScheduledTaskSchedule {
  const error = validateSchedule(schedule)
  if (error) throw new ScheduleValidationError(error)
}

function requireDate(value: Date | string | number, label: string): Date {
  const date = value instanceof Date ? new Date(value.getTime()) : new Date(value)
  if (!Number.isFinite(date.getTime())) throw new ScheduleValidationError(`${label} must be a valid date.`)
  return date
}

function iso(date: Date): string {
  return date.toISOString()
}

function timeParts(time: string): [number, number] {
  return [Number(time.slice(0, 2)), Number(time.slice(3, 5))]
}

/**
 * Resolve both sides of a DST fold and reject nonexistent wall-clock slots.
 * Constructing a Date directly would silently normalize 02:30 to 03:30 during
 * a spring-forward, or always select the first side of a fall-back fold.
 */
function wallClockInstants(date: Date, time: string): Date[] {
  const [hour, minute] = timeParts(time)
  const year = date.getFullYear()
  const month = date.getMonth()
  const day = date.getDate()
  const nominal = new Date(0)
  nominal.setUTCFullYear(year, month, day)
  nominal.setUTCHours(hour, minute, 0, 0)
  const offsets = new Set<number>([
    new Date(nominal.getTime() - 36 * 60 * MINUTE_MS).getTimezoneOffset(),
    new Date(nominal.getTime() + 36 * 60 * MINUTE_MS).getTimezoneOffset(),
  ])
  const instants = new Map<number, Date>()
  for (const offset of offsets) {
    const candidate = new Date(nominal.getTime() + offset * MINUTE_MS)
    if (
      candidate.getFullYear() === year
      && candidate.getMonth() === month
      && candidate.getDate() === day
      && candidate.getHours() === hour
      && candidate.getMinutes() === minute
    ) {
      instants.set(candidate.getTime(), candidate)
    }
  }
  return [...instants.values()].sort((a, b) => a.getTime() - b.getTime())
}

function isEligibleDay(schedule: Exclude<ScheduledTaskSchedule, { kind: 'interval' }>, date: Date): boolean {
  return schedule.kind === 'daily' || date.getDay() === schedule.dayOfWeek
}

function nextCalendarDate(date: Date): Date {
  const next = new Date(date.getFullYear(), date.getMonth(), date.getDate(), 12)
  next.setDate(next.getDate() + 1)
  return next
}

/** Strictly future local-time occurrence. Nonexistent DST slots are skipped. */
export function nextRunAfter(schedule: ScheduledTaskSchedule, after: Date | string | number): string {
  assertValidSchedule(schedule)
  const threshold = requireDate(after, 'after').getTime()
  if (schedule.kind === 'interval') {
    const anchor = Date.parse(schedule.anchorAt)
    const step = schedule.everyMinutes * MINUTE_MS
    const next = threshold < anchor
      ? anchor
      : anchor + (Math.floor((threshold - anchor) / step) + 1) * step
    if (!Number.isSafeInteger(next) || !Number.isFinite(new Date(next).getTime())) {
      throw new ScheduleValidationError('The next interval occurrence is outside the supported date range.')
    }
    return iso(new Date(next))
  }

  const cursor = requireDate(after, 'after')
  cursor.setHours(12, 0, 0, 0)
  // The generous bound also accommodates time zones that skipped a whole day.
  for (let index = 0; index < 800; index += 1) {
    if (isEligibleDay(schedule, cursor)) {
      for (const candidate of wallClockInstants(cursor, schedule.time)) {
        if (candidate.getTime() > threshold) return iso(candidate)
      }
    }
    cursor.setDate(cursor.getDate() + 1)
  }
  throw new ScheduleValidationError('No valid future wall-clock occurrence was found.')
}

/** Latest occurrence at or before `through`, including both instants in a DST fold. */
export function latestOccurrence(schedule: ScheduledTaskSchedule, through: Date | string | number): string | undefined {
  assertValidSchedule(schedule)
  const limit = requireDate(through, 'through').getTime()
  if (schedule.kind === 'interval') {
    const anchor = Date.parse(schedule.anchorAt)
    if (limit < anchor) return undefined
    const step = schedule.everyMinutes * MINUTE_MS
    const value = anchor + Math.floor((limit - anchor) / step) * step
    return Number.isFinite(new Date(value).getTime()) ? iso(new Date(value)) : undefined
  }
  const day = requireDate(through, 'through')
  for (let index = 0; index < 800; index += 1) {
    if (isEligibleDay(schedule, day)) {
      const candidates = wallClockInstants(day, schedule.time).reverse()
      for (const candidate of candidates) {
        if (candidate.getTime() <= limit) return iso(candidate)
      }
    }
    day.setDate(day.getDate() - 1)
  }
  return undefined
}

/** Counts slots in (after, through], without materializing interval histories. */
export function countMissedOccurrences(
  schedule: ScheduledTaskSchedule,
  after: Date | string | number,
  through: Date | string | number,
): number {
  return summarizeMissedOccurrences(schedule, after, through).count
}

export function summarizeMissedOccurrences(
  schedule: ScheduledTaskSchedule,
  after: Date | string | number,
  through: Date | string | number,
): MissedOccurrences {
  assertValidSchedule(schedule)
  const start = requireDate(after, 'after').getTime()
  const end = requireDate(through, 'through').getTime()
  if (end <= start) return { count: 0 }
  if (schedule.kind === 'interval') {
    const anchor = Date.parse(schedule.anchorAt)
    const step = schedule.everyMinutes * MINUTE_MS
    if (end < anchor) return { count: 0 }
    const firstIndex = Math.max(0, Math.floor((start - anchor) / step) + 1)
    const lastIndex = Math.floor((end - anchor) / step)
    const count = Math.max(0, lastIndex - firstIndex + 1)
    if (!count) return { count: 0 }
    return {
      count,
      first: iso(new Date(anchor + firstIndex * step)),
      last: iso(new Date(anchor + lastIndex * step)),
    }
  }

  const cursor = requireDate(after, 'after')
  cursor.setHours(12, 0, 0, 0)
  const endDate = requireDate(through, 'through')
  let count = 0
  let first: string | undefined
  let last: string | undefined
  // Covers the full ECMAScript Date range and prevents malformed-input loops.
  for (let index = 0; index < 4_000_000 && cursor.getTime() <= endDate.getTime() + DAY_MS; index += 1) {
    if (isEligibleDay(schedule, cursor)) {
      for (const candidate of wallClockInstants(cursor, schedule.time)) {
        const value = candidate.getTime()
        if (value > start && value <= end) {
          count += 1
          first ??= iso(candidate)
          last = iso(candidate)
        }
      }
    }
    const next = nextCalendarDate(cursor)
    if (!Number.isFinite(next.getTime()) || next <= cursor) break
    cursor.setTime(next.getTime())
  }
  return { count, first, last }
}

/** Run only the latest miss inside the window; otherwise retain one skip audit. */
export function coalesceMissedOccurrences(
  missed: MissedOccurrences,
  now: Date | string | number,
  windowMs = SCHEDULE_CATCH_UP_WINDOW_MS,
): CoalescedOccurrences {
  if (missed.count <= 0 || !missed.first || !missed.last) return { action: 'skip', missedCount: 0 }
  const cutoff = requireDate(now, 'now').getTime() - windowMs
  return Date.parse(missed.last) >= cutoff
    ? { action: 'run', scheduledFor: missed.last, missedCount: missed.count }
    : { action: 'skip', scheduledFor: missed.first, missedCount: missed.count }
}

export function describeSchedule(schedule: ScheduledTaskSchedule): string {
  assertValidSchedule(schedule)
  if (schedule.kind === 'daily') return `Every day at ${schedule.time}`
  if (schedule.kind === 'weekly') return `Every ${WEEKDAYS[schedule.dayOfWeek]} at ${schedule.time}`
  return `Every ${schedule.everyMinutes} minute${schedule.everyMinutes === 1 ? '' : 's'}, anchored at ${schedule.anchorAt}`
}
