// @vitest-environment jsdom

import { act, renderHook } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { useVisiblePoll } from '@/lib/use-visible-poll';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

it('caps the actual failure retry delay even with positive jitter', async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(0.99);
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const refresh = vi.fn(async () => false);
  const { unmount } = renderHook(() => useVisiblePoll({
    enabled: true,
    immediate: true,
    intervalMs: 900,
    maximumIntervalMs: 1_000,
    refresh,
  }));

  await act(() => vi.advanceTimersByTimeAsync(0));
  expect(refresh).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(999));
  expect(refresh).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(1));
  expect(refresh).toHaveBeenCalledTimes(2);
  unmount();
});
