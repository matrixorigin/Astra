"use client";

import { useCallback, useEffect, useRef } from "react";

type UseVisiblePollOptions = {
  enabled: boolean;
  intervalMs: number | null;
  maximumIntervalMs?: number;
  immediate?: boolean;
  /** Reset the observation when the selected resource changes at the same cadence. */
  resourceKey?: string | null;
  refresh: (signal: AbortSignal) => Promise<boolean>;
};

/** Refresh only while visible. A null interval leaves refresh event-driven. */
export function useVisiblePoll({
  enabled,
  intervalMs,
  maximumIntervalMs = 60_000,
  immediate = false,
  resourceKey,
  refresh,
}: UseVisiblePollOptions) {
  const refreshRef = useRef(refresh);
  const inFlight = useRef<Promise<boolean | null> | null>(null);
  const trigger = useRef<(() => void) | null>(null);

  useEffect(() => {
    refreshRef.current = refresh;
  }, [refresh]);

  useEffect(() => {
    if (!enabled) return;

    const controller = new AbortController();
    const { signal } = controller;
    let queued = false;
    let failures = 0;
    let timer: number | null = null;

    const clearTimer = () => {
      if (timer !== null) {
        window.clearTimeout(timer);
        timer = null;
      }
    };

    const jitter = (delay: number) =>
      Math.max(250, Math.round(delay * (0.8 + Math.random() * 0.4)));

    const schedule = (delay: number, latestDelay = Infinity) => {
      clearTimer();
      if (signal.aborted || document.visibilityState !== "visible") return;
      timer = window.setTimeout(() => {
        timer = null;
        void run();
      }, Math.min(latestDelay, jitter(delay)));
    };

    async function run() {
      if (signal.aborted || document.visibilityState !== "visible") return;
      clearTimer();
      if (inFlight.current !== null) {
        // Keep one follow-up even across effect resets. A cadence change or
        // visibility event cannot start a second request beside the first.
        if (queued) return;
        queued = true;
        await inFlight.current;
        queued = false;
        if (signal.aborted || document.visibilityState !== "visible") return;
      }
      const request = Promise.resolve().then(() => {
        // Cleanup or a visibility change can run before this microtask.
        if (signal.aborted || document.visibilityState !== "visible") return null;
        return refreshRef.current(signal);
      }).catch(() => false);
      inFlight.current = request;
      const succeeded = await request;
      inFlight.current = null;
      if (succeeded === null || signal.aborted || queued || intervalMs === null) return;
      if (succeeded) {
        failures = 0;
        schedule(intervalMs);
      } else {
        failures = Math.min(failures + 1, 6);
        schedule(Math.min(maximumIntervalMs, intervalMs * 2 ** failures), maximumIntervalMs);
      }
    }

    const onVisibilityChange = () => {
      clearTimer();
      if (document.visibilityState === "visible") void run();
    };

    trigger.current = () => void run();
    document.addEventListener("visibilitychange", onVisibilityChange);
    if (immediate) {
      void run();
    } else if (intervalMs !== null) {
      schedule(intervalMs);
    }

    return () => {
      controller.abort();
      trigger.current = null;
      clearTimer();
      document.removeEventListener("visibilitychange", onVisibilityChange);
    };
  }, [enabled, immediate, intervalMs, maximumIntervalMs, resourceKey]);

  return useCallback(() => trigger.current?.(), []);
}
