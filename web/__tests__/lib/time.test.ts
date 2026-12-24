import { vi } from 'vitest';
import { compactRelativeTime, firstName, greetingFor, relativeTime } from '@/lib/utils/time';

describe('time utilities', () => {
  it('selects greeting by local hour', () => {
    expect(greetingFor(new Date('2026-05-08T08:00:00'))).toBe('Morning');
    expect(greetingFor(new Date('2026-05-08T14:00:00'))).toBe('Afternoon');
    expect(greetingFor(new Date('2026-05-08T21:00:00'))).toBe('Evening');
  });

  it('extracts first name with fallback', () => {
    expect(firstName('Astra User')).toBe('Astra');
    expect(firstName('')).toBe('there');
  });
});

describe('relativeTime across daylight-saving changes', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllEnvs();
  });

  it.each([
    ['2026-03-08T07:00:00Z', '2026-03-08T01:30:00-05:00', '30 minutes ago'],
    ['2026-11-01T06:00:00Z', '2026-11-01T01:30:00-04:00', '30 minutes ago'],
    ['2026-03-08T06:30:00Z', '2026-03-08T07:00:00Z', 'in 30 minutes'],
    ['2026-11-01T05:30:00Z', '2026-11-01T06:00:00Z', 'in 30 minutes'],
    ['2026-11-01T06:00:00Z', '2026-11-01T05:59:45Z', 'less than a minute ago'],
    ['2026-03-08T07:00:00Z', '2026-03-08T06:15:00Z', 'about 1 hour ago'],
    ['2026-11-01T06:00:00Z', '2026-11-01T04:30:00Z', 'about 2 hours ago'],
    ['2026-11-01T06:00:00Z', '2026-10-31T06:00:00Z', '1 day ago'],
    ['2026-03-10T07:00:00Z', '2026-03-07T07:00:00Z', '3 days ago'],
  ])('labels the distance from %s to %s', (now, event, expected) => {
    vi.stubEnv('TZ', 'America/New_York');
    expect(new Date(now).getTimezoneOffset()).not.toBe(new Date(event).getTimezoneOffset());
    vi.useFakeTimers();
    vi.setSystemTime(new Date(now));

    expect(relativeTime(event)).toBe(expected);
  });
});

describe('compact relative-time labels', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllEnvs();
  });

  it.each([undefined, null, '', 'not-a-timestamp'])('omits unavailable dates (%s)', (value) => {
    expect(compactRelativeTime(value)).toBe('');
    expect(relativeTime(value)).toBe('unknown');
  });

  it.each([
    ['2026-03-08T07:00:00Z', '2026-03-08T01:59:45-05:00', '15 seconds ago'],
    ['2026-11-01T05:59:45Z', '2026-11-01T01:00:00-05:00', 'in 15 seconds'],
    ['2026-03-08T07:00:00Z', '2026-03-08T01:30:00-05:00', '30 minutes ago'],
    ['2026-11-01T05:30:00Z', '2026-11-01T01:00:00-05:00', 'in 30 minutes'],
    ['2026-11-01T07:00:00Z', '2026-11-01T01:30:00-04:00', '2 hours ago'],
    ['2026-03-08T05:30:00Z', '2026-03-08T03:00:00-04:00', 'in 2 hours'],
  ])('uses strict elapsed labels across clock changes from %s to %s', (now, event, expected) => {
    vi.stubEnv('TZ', 'America/New_York');
    expect(new Date(now).getTimezoneOffset()).not.toBe(new Date(event).getTimezoneOffset());
    vi.useFakeTimers();
    vi.setSystemTime(new Date(now));

    expect(compactRelativeTime(event)).toBe(expected);
  });
});
