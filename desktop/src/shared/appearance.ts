export const THEME_PRESETS = ['terracotta', 'forest', 'mint', 'ocean'] as const
export const THEME_MODES = ['light', 'dark', 'system'] as const

export type ThemePreset = (typeof THEME_PRESETS)[number]
export type ThemeMode = (typeof THEME_MODES)[number]
export type ResolvedThemeMode = Exclude<ThemeMode, 'system'>

export interface AppearancePreferences {
  themePreset: ThemePreset
  themeMode: ThemeMode
}

export const DEFAULT_APPEARANCE: AppearancePreferences = {
  themePreset: 'terracotta',
  themeMode: 'light',
}

export function isThemePreset(value: unknown): value is ThemePreset {
  return typeof value === 'string' && (THEME_PRESETS as readonly string[]).includes(value)
}

export function isThemeMode(value: unknown): value is ThemeMode {
  return typeof value === 'string' && (THEME_MODES as readonly string[]).includes(value)
}

export function normalizeAppearance(settings: { themePreset?: unknown; themeMode?: unknown }): AppearancePreferences {
  return {
    themePreset: isThemePreset(settings.themePreset) ? settings.themePreset : DEFAULT_APPEARANCE.themePreset,
    themeMode: isThemeMode(settings.themeMode) ? settings.themeMode : DEFAULT_APPEARANCE.themeMode,
  }
}

export function resolveThemeMode(mode: ThemeMode, systemDark: boolean): ResolvedThemeMode {
  return mode === 'system' ? (systemDark ? 'dark' : 'light') : mode
}
