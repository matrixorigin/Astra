import { formatDistance, formatDistanceToNowStrict, getDefaultOptions } from 'date-fns';
import { enUS } from 'date-fns/locale/en-US';

export function relativeTime(value?: string | null) {
  if (!value) {
    return 'unknown';
  }

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return 'unknown';
  }

  const now = new Date();
  const elapsed = date.getTime() - now.getTime();
  const minutes = Math.round(Math.abs(elapsed) / 60_000);
  const offsetChange = Math.abs(date.getTimezoneOffset() - now.getTimezoneOffset());

  // date-fns normally counts wall-clock minutes. Use elapsed time until
  // both clocks have passed a day, so a fallback cannot turn 24h into 23h.
  if (offsetChange && minutes < 24 * 60 + offsetChange) {
    const locale = getDefaultOptions().locale ?? enUS;
    const options = { addSuffix: true, comparison: elapsed < 0 ? -1 : 1 } as const;
    if (minutes === 0) return locale.formatDistance('lessThanXMinutes', 1, options);
    if (minutes < 45) return locale.formatDistance('xMinutes', minutes, options);
    if (minutes < 24 * 60) return locale.formatDistance('aboutXHours', Math.round(minutes / 60), options);
    return locale.formatDistance('xDays', 1, options);
  }

  return formatDistance(date, now, { addSuffix: true });
}

export function compactRelativeTime(value?: string | null) {
  if (!value) {
    return '';
  }

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return '';
  }

  return formatDistanceToNowStrict(date, { addSuffix: true });
}

export function greetingFor(date = new Date()) {
  const hour = date.getHours();
  if (hour < 12) {
    return 'Morning';
  }
  if (hour < 18) {
    return 'Afternoon';
  }
  return 'Evening';
}

export function firstName(name?: string | null) {
  const trimmed = name?.trim();
  if (!trimmed) {
    return 'there';
  }
  return trimmed.split(/\s+/)[0] ?? trimmed;
}
