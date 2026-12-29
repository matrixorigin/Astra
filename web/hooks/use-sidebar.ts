'use client';

import { useEffect, useRef, useState } from 'react';
import { readPreference, savePreference } from '@/lib/utils/local-preferences';

const KEY = 'astra.sidebar.collapsed';

export function useSidebar() {
  const [collapsed, setCollapsed] = useState(false);
  const toggled = useRef(false);

  useEffect(() => {
    setCollapsed(readPreference(KEY) === 'true');
  }, []);

  // Persist only user changes, never the initial render's fallback.
  useEffect(() => {
    if (toggled.current) savePreference(KEY, String(collapsed));
  }, [collapsed]);

  function toggle() {
    toggled.current = true;
    setCollapsed((value) => !value);
  }

  return { collapsed, toggle };
}
