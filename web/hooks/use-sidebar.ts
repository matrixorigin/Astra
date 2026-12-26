'use client';

import { useEffect, useRef, useState } from 'react';

const KEY = 'astra.sidebar.collapsed';

export function useSidebar() {
  const [collapsed, setCollapsed] = useState(false);
  const hasToggled = useRef(false);

  useEffect(() => {
    try {
      setCollapsed(window.localStorage.getItem(KEY) === 'true');
    } catch {
      // Keep the expanded default when browser storage is unavailable.
    }
  }, []);

  useEffect(() => {
    // Do not overwrite a stored preference with the initial render's default.
    if (!hasToggled.current) return;
    try {
      window.localStorage.setItem(KEY, String(collapsed));
    } catch {
      // The sidebar can still change for this visit without a saved preference.
    }
  }, [collapsed]);

  function toggle() {
    hasToggled.current = true;
    setCollapsed((value) => !value);
  }

  return { collapsed, toggle };
}
