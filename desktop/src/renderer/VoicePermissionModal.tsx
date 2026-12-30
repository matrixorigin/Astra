import { useCallback, useEffect, useRef, useState } from 'react'
import { App as AntApp, Alert, Button, Modal, Tag } from 'antd'
import { AudioOutlined, ReloadOutlined, SettingOutlined } from '@ant-design/icons'
import type { VoiceDictationStatus, VoicePermissionSnapshot, VoicePermissionStatus } from '@shared/types'

const permissionLabels: Record<VoicePermissionStatus, string> = {
  unknown: '尚未检查',
  granted: '已允许',
  denied: '未允许',
  notDetermined: '尚未授权',
  restricted: '受限制',
  unavailable: '无法检查',
}

const permissionColors: Record<VoicePermissionStatus, string> = {
  unknown: 'default',
  granted: 'success',
  denied: 'warning',
  notDetermined: 'processing',
  restricted: 'warning',
  unavailable: 'error',
}

const dictationLabels: Record<VoiceDictationStatus, string> = {
  unknown: '转写时验证',
  enabled: '已开启',
  disabled: '已关闭',
}

const initialSnapshot: VoicePermissionSnapshot = {
  supported: true,
  microphone: 'unknown',
  speech: 'unknown',
  dictation: 'unknown',
  ready: false,
}

export function VoicePermissionModal({
  open,
  initialDictation = 'unknown',
  onClose,
}: {
  open: boolean
  initialDictation?: VoiceDictationStatus
  onClose: () => void
}) {
  const { message } = AntApp.useApp()
  const [snapshot, setSnapshot] = useState<VoicePermissionSnapshot>(initialSnapshot)
  const [busy, setBusy] = useState(false)
  const generation = useRef(0)

  const refresh = useCallback(async () => {
    const current = ++generation.current
    setBusy(true)
    try {
      const value = await window.astraDesktop.checkVoicePermissions()
      if (current === generation.current) setSnapshot(value)
    } catch (cause) {
      if (current === generation.current) {
        setSnapshot({ ...initialSnapshot, supported: false, error: cause instanceof Error ? cause.message : String(cause) })
      }
    } finally {
      if (current === generation.current) setBusy(false)
    }
  }, [])

  useEffect(() => {
    if (!open) return
    generation.current += 1
    setSnapshot({ ...initialSnapshot, dictation: initialDictation })
    void refresh()
    const onFocus = () => void refresh()
    window.addEventListener('focus', onFocus)
    return () => {
      generation.current += 1
      window.removeEventListener('focus', onFocus)
    }
  }, [open, initialDictation, refresh])

  const openSettings = async (section: 'microphone' | 'speech' | 'dictation') => {
    try {
      await window.astraDesktop.openVoicePrivacySettings(section)
    } catch (cause) {
      message.error(cause instanceof Error ? cause.message : String(cause))
    }
  }

  const request = async () => {
    if (busy) return
    const current = ++generation.current
    setBusy(true)
    try {
      const value = await window.astraDesktop.requestVoicePermissions()
      if (current !== generation.current) return
      setSnapshot(value)
      if (value.microphone === 'denied') await openSettings('microphone')
      else if (value.speech === 'denied') await openSettings('speech')
      else if (value.dictation === 'disabled') await openSettings('dictation')
    } catch (cause) {
      if (current === generation.current) {
        setSnapshot({ ...initialSnapshot, supported: false, error: cause instanceof Error ? cause.message : String(cause) })
      }
    } finally {
      if (current === generation.current) setBusy(false)
    }
  }

  const permissionsGranted = snapshot.microphone === 'granted' && snapshot.speech === 'granted'
  const settingsSection = snapshot.microphone === 'denied' ? 'microphone' : snapshot.speech === 'denied' ? 'speech' : 'dictation'

  return (
    <Modal
      title="配置语音输入"
      className="voice-permission-modal"
      open={open}
      width={480}
      centered
      closable={!busy}
      keyboard={!busy}
      mask={{ closable: false }}
      onCancel={() => { if (!busy) onClose() }}
      footer={(
        <div className="voice-permission-actions">
          <Button type="text" disabled={busy} onClick={onClose}>稍后设置</Button>
          <Button icon={<SettingOutlined />} disabled={busy || !snapshot.supported} onClick={() => void openSettings(settingsSection)}>系统设置</Button>
          <Button
            type={permissionsGranted ? 'default' : 'primary'}
            icon={permissionsGranted ? <ReloadOutlined /> : <AudioOutlined />}
            loading={busy}
            disabled={!snapshot.supported}
            onClick={() => void request()}
          >
            {permissionsGranted ? '重新检查' : '允许语音访问'}
          </Button>
        </div>
      )}
    >
      <div className="voice-permission-control">
        <div className="voice-permission-summary">
          <AudioOutlined />
          <div className="voice-permission-copy">
            <strong>麦克风与语音识别</strong>
            <span>只在你主动录音时使用麦克风，文字在本机转写，不会把音频发送到云端。</span>
          </div>
        </div>
        <div className="voice-permission-list">
          <div><span>麦克风</span><Tag color={permissionColors[snapshot.microphone]}>{permissionLabels[snapshot.microphone]}</Tag></div>
          <div><span>语音识别</span><Tag color={permissionColors[snapshot.speech]}>{permissionLabels[snapshot.speech]}</Tag></div>
          <div><span>Siri 与听写</span><Tag color={snapshot.dictation === 'disabled' ? 'warning' : snapshot.dictation === 'enabled' ? 'success' : 'default'}>{dictationLabels[snapshot.dictation]}</Tag></div>
        </div>
        {snapshot.error && <Alert type="error" showIcon title="语音权限检查失败" description={snapshot.error} />}
        {!snapshot.error && (snapshot.microphone === 'denied' || snapshot.speech === 'denied') && (
          <Alert type="warning" showIcon title="语音权限尚未开启" description="已为你打开对应的 macOS 隐私设置。开启 Astra Speech Helper 的权限后，返回这里重新检查。" />
        )}
        {!snapshot.error && snapshot.dictation === 'disabled' && (
          <Alert
            type="warning"
            showIcon
            title="还需要开启听写"
            description="打开系统设置 → 键盘 → 听写并开启。Astra 只使用设备端识别，不需要开启 Siri 语音助手。"
            action={<Button size="small" onClick={() => void openSettings('dictation')}>打开听写设置</Button>}
          />
        )}
        {!snapshot.error && snapshot.ready && (
          <Alert type="success" showIcon title="语音权限已配置" description="现在可以开始语音输入。Astra 会在每次转写时再次确认听写服务可用。" />
        )}
        {!snapshot.error && snapshot.microphone === 'notDetermined' && (
          <p className="settings-help">点击“允许语音访问”后，在 macOS 弹窗中分别允许麦克风和语音识别。系统会保存这些选择。</p>
        )}
      </div>
    </Modal>
  )
}
