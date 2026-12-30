import { Radio, Segmented } from 'antd'
import { DesktopOutlined, MoonOutlined, SunOutlined } from '@ant-design/icons'
import { isThemeMode, isThemePreset, type AppearancePreferences, type ResolvedThemeMode, type ThemePreset } from '@shared/appearance'
import { themePresets } from './theme'

interface AppearanceSettingsProps {
  value: AppearancePreferences
  resolvedMode: ResolvedThemeMode
  onChange: (value: Partial<AppearancePreferences>) => void
}

function ThemePreview({ preset, mode }: { preset: ThemePreset; mode: ResolvedThemeMode }) {
  return (
    <span className={`theme-preview theme-preview-${preset} ${mode === 'dark' ? 'is-dark' : ''}`} aria-hidden="true">
      <span className="theme-preview-top"><i /><i /></span>
      <span className="theme-preview-body">
        <span className="theme-preview-side"><i /><i /><i /></span>
        <span className="theme-preview-main"><i /><i /><b /></span>
      </span>
    </span>
  )
}

export function AppearanceSettings({ value, resolvedMode, onChange }: AppearanceSettingsProps) {
  return (
    <>
      <div className="appearance-mode-setting">
        <div>
          <strong>主题模式</strong>
          <p className="settings-help">浅色、深色或跟随 macOS 系统外观。</p>
        </div>
        <div role="group" aria-label="主题模式">
          <Segmented
            block
            value={value.themeMode}
            options={[
              { value: 'light', label: '浅色', icon: <SunOutlined /> },
              { value: 'dark', label: '深色', icon: <MoonOutlined /> },
              { value: 'system', label: '跟随系统', icon: <DesktopOutlined /> },
            ]}
            onChange={(mode) => {
              if (isThemeMode(mode)) onChange({ themeMode: mode })
            }}
          />
        </div>
      </div>
      <div className="appearance-preset-setting">
        <strong>界面主题</strong>
        <p className="settings-help">选择整套工作台的配色，选择后立即生效。</p>
        <Radio.Group
          className="theme-preset-grid"
          value={value.themePreset}
          onChange={(event) => {
            if (isThemePreset(event.target.value)) onChange({ themePreset: event.target.value })
          }}
        >
          {themePresets.map((preset) => (
            <Radio
              key={preset.value}
              value={preset.value}
              className={value.themePreset === preset.value ? 'is-selected' : ''}
              classNames={{ root: 'theme-choice', icon: 'theme-choice-icon', label: 'theme-choice-label' }}
            >
              <span className="theme-choice-content">
                <ThemePreview preset={preset.value} mode={resolvedMode} />
                <span className="theme-choice-copy">
                  <strong>{preset.label}</strong>
                  <small>{preset.description}</small>
                </span>
              </span>
            </Radio>
          ))}
        </Radio.Group>
      </div>
    </>
  )
}
