import { theme as antdTheme, type ThemeConfig } from 'antd'
import type { ResolvedThemeMode, ThemePreset } from '@shared/appearance'

interface ThemePalette {
  accent: string
  accentSoft: string
  surface: string
  canvas: string
  sidebar: string
  text: string
  muted: string
  faint: string
  border: string
  elevated: string
}

export const themePresets: Array<{
  value: ThemePreset
  label: string
  description: string
}> = [
  { value: 'terracotta', label: '陶土', description: '温暖清晰' },
  { value: 'forest', label: '森林', description: '沉稳自然' },
  { value: 'mint', label: '薄荷', description: '清爽柔和' },
  { value: 'ocean', label: '海洋', description: '冷静专注' },
]

export const themePalettes: Record<ThemePreset, Record<ResolvedThemeMode, ThemePalette>> = {
  terracotta: {
    light: {
      accent: '#c76442', accentSoft: '#f8ece6', surface: '#ffffff', canvas: '#f7f8fa', sidebar: '#eff1ee',
      text: '#242725', muted: '#707670', faint: '#959b95', border: '#dfe3de', elevated: '#ffffff',
    },
    dark: {
      accent: '#e08a68', accentSoft: '#3b2b25', surface: '#222624', canvas: '#191d1b', sidebar: '#202522',
      text: '#edf0ec', muted: '#adb6ae', faint: '#858f87', border: '#39413b', elevated: '#292e2b',
    },
  },
  forest: {
    light: {
      accent: '#3f6b57', accentSoft: '#e9f0eb', surface: '#ffffff', canvas: '#f4f6f3', sidebar: '#e9ede8',
      text: '#232824', muted: '#667067', faint: '#8b958d', border: '#d6ded6', elevated: '#ffffff',
    },
    dark: {
      accent: '#83ae94', accentSoft: '#26382d', surface: '#222624', canvas: '#191d1b', sidebar: '#202522',
      text: '#edf0ec', muted: '#adb6ae', faint: '#858f87', border: '#39413b', elevated: '#292e2b',
    },
  },
  mint: {
    light: {
      accent: '#287c72', accentSoft: '#e5f2ee', surface: '#ffffff', canvas: '#f2f7f5', sidebar: '#e7f0ec',
      text: '#22302c', muted: '#61736c', faint: '#87978f', border: '#d4e2dc', elevated: '#ffffff',
    },
    dark: {
      accent: '#69b9a9', accentSoft: '#203732', surface: '#222624', canvas: '#191d1b', sidebar: '#202522',
      text: '#edf0ec', muted: '#adb6ae', faint: '#858f87', border: '#39413b', elevated: '#292e2b',
    },
  },
  ocean: {
    light: {
      accent: '#456fa0', accentSoft: '#e8eef6', surface: '#ffffff', canvas: '#f4f6f9', sidebar: '#e9edf3',
      text: '#242a32', muted: '#687383', faint: '#8f99a7', border: '#d8dfe8', elevated: '#ffffff',
    },
    dark: {
      accent: '#8aaed6', accentSoft: '#273444', surface: '#222624', canvas: '#191d1b', sidebar: '#202522',
      text: '#edf0ec', muted: '#adb6ae', faint: '#858f87', border: '#39413b', elevated: '#292e2b',
    },
  },
}

export function createAntTheme(preset: ThemePreset, mode: ResolvedThemeMode): ThemeConfig {
  const palette = themePalettes[preset][mode]
  return {
    algorithm: mode === 'dark' ? antdTheme.darkAlgorithm : antdTheme.defaultAlgorithm,
    token: {
      colorPrimary: palette.accent,
      colorInfo: palette.accent,
      colorText: palette.text,
      colorTextSecondary: palette.muted,
      colorTextTertiary: palette.faint,
      colorBorder: palette.border,
      colorBgContainer: palette.surface,
      colorBgElevated: palette.elevated,
      colorBgLayout: palette.canvas,
      borderRadius: 8,
      fontFamily: '-apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", sans-serif',
      controlHeight: 32,
    },
    components: {
      Button: {
        controlHeight: 32,
        controlHeightSM: 24,
        primaryShadow: 'none',
        defaultShadow: 'none',
        dangerShadow: 'none',
      },
      Select: {
        controlHeight: 32,
      },
      Input: {
        controlHeight: 32,
      },
      Segmented: {
        trackBg: palette.sidebar,
        itemSelectedBg: palette.surface,
        itemSelectedColor: palette.text,
      },
    },
  }
}
