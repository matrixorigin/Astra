import { useEffect, useState } from 'react'
import { App as AntApp, Button, Select, Tooltip } from 'antd'
import { AudioOutlined, CloseOutlined, LoadingOutlined, SettingOutlined, StopOutlined } from '@ant-design/icons'
import type { VoiceInputLocale, VoiceInputState } from '@shared/types'

const initialState: VoiceInputState = { status: 'idle', locale: 'zh-CN', elapsedMs: 0 }

export function VoiceInput({
  disabled,
  onConfigurePermissions,
  onTranscript,
}: {
  disabled?: boolean
  onConfigurePermissions: () => void
  onTranscript: (text: string) => void
}) {
  const { message } = AntApp.useApp()
  const [state, setState] = useState<VoiceInputState>(initialState)
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    let active = true
    void window.astraDesktop.getVoiceInputState().then((value) => { if (active) setState(value) }).catch(() => undefined)
    const unsubscribe = window.astraDesktop.onVoiceState((value) => { if (active) setState(value) })
    return () => {
      active = false
      unsubscribe()
      void window.astraDesktop.cancelVoiceInput().catch(() => undefined)
    }
  }, [])

  const start = async () => {
    if (busy || disabled) return
    setBusy(true)
    try {
      setState(await window.astraDesktop.startVoiceInput(state.locale))
    } catch (cause) {
      message.error(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusy(false)
    }
  }

  const stop = async () => {
    if (busy) return
    setBusy(true)
    try {
      const result = await window.astraDesktop.stopVoiceInput()
      if (result.text.trim()) onTranscript(result.text)
    } catch (cause) {
      message.error(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusy(false)
    }
  }

  const cancel = async () => {
    if (busy) return
    setBusy(true)
    try {
      await window.astraDesktop.cancelVoiceInput()
    } catch (cause) {
      message.error(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusy(false)
    }
  }

  const permissionError = state.code === 'microphone_denied' || state.code === 'speech_denied' || state.code === 'dictation_disabled' || state.code === 'recognizer_unavailable'

  if (state.status === 'recording' || state.status === 'requesting' || state.status === 'transcribing') {
    const recording = state.status === 'recording'
    return (
      <div className="voice-control is-active" aria-live="polite">
        <span className="voice-status">
          {recording ? <AudioOutlined /> : <LoadingOutlined spin />}
          {recording ? `录音中 ${formatElapsed(state.elapsedMs)}` : state.status === 'transcribing' ? '正在转文字…' : '正在请求权限…'}
        </span>
        <Tooltip title="停止并转文字"><Button type="text" size="small" icon={<StopOutlined />} aria-label="停止语音输入" disabled={!recording || busy} loading={busy && !recording} onClick={() => void stop()} /></Tooltip>
        <Tooltip title="取消录音"><Button type="text" size="small" icon={<CloseOutlined />} aria-label="取消语音输入" disabled={busy} onClick={() => void cancel()} /></Tooltip>
      </div>
    )
  }

  return (
    <div className="voice-control">
      <Select
        size="small"
        value={state.locale}
        aria-label="语音语言"
        className="voice-locale"
        disabled={disabled || busy}
        options={[{ value: 'zh-CN', label: '中文' }, { value: 'en-US', label: 'EN' }]}
        onChange={(locale: VoiceInputLocale) => setState((current) => ({ ...current, locale }))}
      />
      <Tooltip title="语音输入（本地转文字）"><Button type="text" size="small" icon={<AudioOutlined />} aria-label="开始语音输入" disabled={disabled || busy} loading={busy} onClick={() => void start()} /></Tooltip>
      <Tooltip title="语音权限配置"><Button type="text" size="small" icon={<SettingOutlined />} aria-label="语音权限配置" disabled={disabled || busy} onClick={onConfigurePermissions} /></Tooltip>
      {state.status === 'error' && (
        <span className="voice-error" role="alert">
          {state.error || '语音输入不可用'}
          {permissionError && <Button type="link" size="small" onClick={onConfigurePermissions}>一键配置</Button>}
        </span>
      )}
    </div>
  )
}

function formatElapsed(milliseconds: number): string {
  const seconds = Math.max(0, Math.floor(milliseconds / 1000))
  return `${String(Math.floor(seconds / 60)).padStart(2, '0')}:${String(seconds % 60).padStart(2, '0')}`
}
