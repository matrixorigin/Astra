// Preferences are an optional cache. Browser policy can even block the getter.
export function readPreference(key: string): string | null {
  if (typeof window === 'undefined') return null;
  try {
    return window.localStorage.getItem(key);
  } catch {
    return null;
  }
}

export function savePreference(key: string, value: string | null) {
  if (value !== null) {
    try {
      window.localStorage.setItem(key, value);
      return;
    } catch {
      // A full store may still contain an obsolete workspace or model.
    }
  }
  try {
    window.localStorage.removeItem(key);
  } catch {
    // The current selection remains usable even when storage is disabled.
  }
}
