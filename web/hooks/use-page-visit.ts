'use client';

import { useCallback, useLayoutEffect, useRef } from 'react';

// A server mutation may finish after navigation. Capture its originating visit
// before awaiting it. Activity can hide and restore the same component instance.
export function usePageVisit(pageKey?: string) {
  const visit = useRef(0);
  useLayoutEffect(() => () => {
    visit.current++;
  }, [pageKey]);

  return useCallback(() => {
    const started = visit.current;
    const path = window.location.pathname;
    return () => started === visit.current && path === window.location.pathname;
  }, []);
}
