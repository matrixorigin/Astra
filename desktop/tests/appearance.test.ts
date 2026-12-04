import { describe, expect, it } from 'vitest'
import { theme as antdTheme } from 'antd'
import {
  DEFAULT_APPEARANCE,
  isThemeMode,
  isThemePreset,
  normalizeAppearance,
  resolveThemeMode,
  THEME_MODES,
  THEME_PRESETS,
} from '../src/shared/appearance'
import { createAntTheme, themePalettes, themePresets } from '../src/renderer/theme'

describe('appearance preferences', () => {
  it('keeps the existing light terracotta appearance as the default', () => {
    expect(DEFAULT_APPEARANCE).toEqual({ themePreset: 'terracotta', themeMode: 'light' })
    expect(normalizeAppearance({})).toEqual(DEFAULT_APPEARANCE)
  })

  it('accepts only supported theme preferences', () => {
    for (const preset of THEME_PRESETS) expect(isThemePreset(preset)).toBe(true)
    for (const mode of THEME_MODES) expect(isThemeMode(mode)).toBe(true)
    expect(isThemePreset('unknown')).toBe(false)
    expect(isThemeMode('unknown')).toBe(false)
    expect(normalizeAppearance({ themePreset: 'unknown', themeMode: 'unknown' })).toEqual(DEFAULT_APPEARANCE)
  })

  it('resolves system mode from the current macOS appearance', () => {
    expect(resolveThemeMode('light', true)).toBe('light')
    expect(resolveThemeMode('dark', false)).toBe('dark')
    expect(resolveThemeMode('system', false)).toBe('light')
    expect(resolveThemeMode('system', true)).toBe('dark')
  })
})

describe('theme palettes', () => {
  it('provides light and dark palettes for every visible preset', () => {
    expect(themePresets.map((preset) => preset.value)).toEqual(THEME_PRESETS)
    for (const preset of THEME_PRESETS) {
      expect(themePalettes[preset].light.accent).not.toBe(themePalettes[preset].dark.accent)
      expect(themePalettes[preset].light.surface).not.toBe(themePalettes[preset].dark.surface)
    }
  })

  it('uses the selected accent and matching Ant Design algorithm', () => {
    const light = createAntTheme('forest', 'light')
    const dark = createAntTheme('forest', 'dark')
    expect(light.token?.colorPrimary).toBe(themePalettes.forest.light.accent)
    expect(light.algorithm).toBe(antdTheme.defaultAlgorithm)
    expect(dark.token?.colorPrimary).toBe(themePalettes.forest.dark.accent)
    expect(dark.token?.colorBgElevated).toBe(themePalettes.forest.dark.elevated)
    expect(dark.algorithm).toBe(antdTheme.darkAlgorithm)
  })
})
