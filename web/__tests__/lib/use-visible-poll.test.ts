// @vitest-environment jsdom

import { act, renderHook } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { useVisiblePoll } from '@/lib/use-visible-poll';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

it('starts only one immediate refresh when Strict Mode replays effects', async () => {
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const refresh = vi.fn(async () => true);
  const { unmount } = renderHook(() => useVisiblePoll({
    enabled: true, immediate: true, intervalMs: null, refresh,
  }), { reactStrictMode: true });

  await act(async () => {});
  expect(refresh).toHaveBeenCalledTimes(1);
  unmount();
});

it('does not start a queued refresh after immediate unmount', async () => {
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const refresh = vi.fn(async () => true);
  const { unmount } = renderHook(() => useVisiblePoll({
    enabled: true, immediate: true, intervalMs: null, refresh,
  }));

  unmount();
  await act(async () => {});
  expect(refresh).not.toHaveBeenCalled();
});

it('defers a queued refresh if the page is hidden before dispatch', async () => {
  const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const refresh = vi.fn(async () => true);
  const { unmount } = renderHook(() => useVisiblePoll({
    enabled: true, immediate: true, intervalMs: null, refresh,
  }));

  visibility.mockReturnValue('hidden');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  expect(refresh).not.toHaveBeenCalled();
  visibility.mockReturnValue('visible');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  expect(refresh).toHaveBeenCalledTimes(1);
  unmount();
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

it('pauses while hidden, refreshes on return, and stops after unmount', async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(0.5);
  const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
  const refresh = vi.fn(async () => true);
  const { unmount } = renderHook(() => useVisiblePoll({
    enabled: true,
    immediate: true,
    intervalMs: 1_000,
    refresh,
  }));

  await act(() => vi.advanceTimersByTimeAsync(5_000));
  expect(refresh).not.toHaveBeenCalled();

  visibility.mockReturnValue('visible');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  expect(refresh).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(1_000));
  expect(refresh).toHaveBeenCalledTimes(2);

  visibility.mockReturnValue('hidden');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  await act(() => vi.advanceTimersByTimeAsync(5_000));
  expect(refresh).toHaveBeenCalledTimes(2);

  unmount();
  visibility.mockReturnValue('visible');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  expect(refresh).toHaveBeenCalledTimes(2);
});

it('serializes a burst of manual refreshes across a cadence change', async () => {
  vi.useFakeTimers();
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  let finishFirst!: (success: boolean) => void;
  const first = new Promise<boolean>((resolve) => { finishFirst = resolve; });
  const refresh = vi.fn(() => first);
  const replacement = vi.fn(async () => true);
  const { result, rerender, unmount } = renderHook(
    ({ intervalMs, refresh }) => useVisiblePoll({
      enabled: true,
      immediate: intervalMs !== null,
      intervalMs,
      refresh,
    }),
    { initialProps: { intervalMs: 1_000 as number | null, refresh } },
  );

  await act(() => vi.advanceTimersByTimeAsync(0));
  expect(refresh).toHaveBeenCalledTimes(1);
  rerender({ intervalMs: null, refresh: replacement });
  await act(async () => { result.current(); result.current(); });
  expect(replacement).not.toHaveBeenCalled();

  await act(async () => { finishFirst(true); });
  expect(replacement).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(5_000));
  expect(replacement).toHaveBeenCalledTimes(1);
  unmount();
});

it('backs off on a rejected refresh and restores its cadence after success', async () => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(0.5);
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const refresh = vi.fn(async () => true)
    .mockRejectedValueOnce(new Error('temporary refresh failure'))
    .mockResolvedValueOnce(true)
    .mockRejectedValueOnce(new Error('another temporary refresh failure'));
  const { unmount } = renderHook(() => useVisiblePoll({
    enabled: true,
    immediate: true,
    intervalMs: 1_000,
    refresh,
  }));

  await act(() => vi.advanceTimersByTimeAsync(0));
  expect(refresh).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(1_999));
  expect(refresh).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(1));
  expect(refresh).toHaveBeenCalledTimes(2);
  await act(() => vi.advanceTimersByTimeAsync(999));
  expect(refresh).toHaveBeenCalledTimes(2);
  await act(() => vi.advanceTimersByTimeAsync(1));
  expect(refresh).toHaveBeenCalledTimes(3);
  await act(() => vi.advanceTimersByTimeAsync(1_999));
  expect(refresh).toHaveBeenCalledTimes(3);
  await act(() => vi.advanceTimersByTimeAsync(1));
  expect(refresh).toHaveBeenCalledTimes(4);
  unmount();
});

it('drops a queued follow-up if hidden before the active refresh settles', async () => {
  const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const first = Promise.withResolvers<boolean>();
  const second = Promise.withResolvers<boolean>();
  const refresh = vi.fn<() => Promise<boolean>>()
    .mockReturnValueOnce(first.promise)
    .mockReturnValueOnce(second.promise)
    .mockResolvedValue(true);
  const { result, unmount } = renderHook(() => useVisiblePoll({
    enabled: true, immediate: true, intervalMs: null, refresh,
  }));
  await act(async () => {});
  expect(refresh).toHaveBeenCalledTimes(1);

  visibility.mockReturnValue('hidden');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  visibility.mockReturnValue('visible');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); result.current(); });
  expect(refresh).toHaveBeenCalledTimes(1);

  visibility.mockReturnValue('hidden');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); first.resolve(true); });
  expect(refresh).toHaveBeenCalledTimes(1);

  visibility.mockReturnValue('visible');
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')); });
  expect(refresh).toHaveBeenCalledTimes(2);

  await act(async () => { result.current(); result.current(); });
  expect(refresh).toHaveBeenCalledTimes(2);
  unmount();
  await act(async () => { second.resolve(true); });
  expect(refresh).toHaveBeenCalledTimes(2);
});
