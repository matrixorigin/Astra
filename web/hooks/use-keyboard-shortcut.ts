'use client';

import { useEffect } from 'react';
import { isImeConfirmation } from '@/lib/utils/keyboard';

export function useKeyboardShortcut(
  match: (event: KeyboardEvent) => boolean,
  handler: () => void,
) {
  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      if (event.defaultPrevented || isImeConfirmation(event) || !match(event)) return;
      event.preventDefault();
      if (!event.repeat) handler();
    }
    // Claim app shortcuts before a nested command menu uses Ctrl+K for navigation.
    window.addEventListener('keydown', onKeyDown, true);
    return () => window.removeEventListener('keydown', onKeyDown, true);
  }, [handler, match]);
}
