import { useEffect, useState, type ReactNode } from 'react'
import { Alert, App, Button, Input, Popconfirm, Progress } from 'antd'
import { CheckCircleOutlined, CloudDownloadOutlined, ReloadOutlined, RocketOutlined, SaveOutlined } from '@ant-design/icons'
import type { UpdatePhase, UpdateSnapshot } from '@shared/types'

interface UpdateSettingsProps {
  value: UpdateSnapshot
  feedUrl: string
  onSaveFeedUrl: (value: string) => Promise<void>
  onCheck: () => Promise<UpdateSnapshot>
  onDownload: () => Promise<UpdateSnapshot>
  onInstall: () => Promise<void>
}

const phaseLabels: Record<UpdatePhase, string> = {
  idle: '尚未检查更新',
  checking: '正在检查更新…',
  available: '发现新版本',
  downloading: '正在下载更新…',
  downloaded: '更新已下载',
  installing: '正在安装并准备重启…',
  'up-to-date': '已是最新版本',
  unconfigured: '尚未配置更新源',
  unsupported: '当前环境不支持自动更新',
  error: '更新失败',
}

function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 MB'
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`
}

export function UpdateSettings({ value, feedUrl, onSaveFeedUrl, onCheck, onDownload, onInstall }: UpdateSettingsProps) {
  const { message } = App.useApp()
  const [draftFeedUrl, setDraftFeedUrl] = useState(feedUrl)
  const [busy, setBusy] = useState<'save' | 'check' | 'download' | 'install' | null>(null)

  useEffect(() => setDraftFeedUrl(feedUrl), [feedUrl])

  const run = async (action: 'save' | 'check' | 'download' | 'install', operation: () => Promise<unknown>, success?: string) => {
    if (busy) return
    setBusy(action)
    try {
      await operation()
      if (success) message.success(success)
    } catch (error) {
      message.error(error instanceof Error ? error.message : String(error))
    } finally {
      setBusy(null)
    }
  }

  const startDownload = () => void run('download', async () => {
    const result = await onDownload()
    if (result.phase !== 'downloaded') throw new Error(result.error || '更新下载失败。')
  }, '更新下载完成，可以安装')

  let primaryAction: ReactNode
  if (value.phase === 'available' || value.canDownload) {
    primaryAction = <Button className="update-primary-action" type="primary" icon={<CloudDownloadOutlined />} loading={busy === 'download'} disabled={Boolean(busy)} onClick={startDownload}>{value.canDownload && value.phase === 'error' ? '重试下载' : '下载更新'}</Button>
  } else if (value.phase === 'downloading') {
    primaryAction = <Button className="update-primary-action" type="primary" icon={<CloudDownloadOutlined />} loading disabled>下载中</Button>
  } else if (value.phase === 'downloaded') {
    primaryAction = (
      <Popconfirm
        trigger="click"
        title="安装更新并重启？"
        description="Astra Desktop 将关闭并安装已下载的版本；请先处理未发送的输入。"
        okText="安装并重启"
        cancelText="取消"
        onConfirm={() => void run('install', onInstall)}
      >
        <Button className="update-primary-action" type="primary" icon={<RocketOutlined />} loading={busy === 'install'} disabled={Boolean(busy)}>安装并重启</Button>
      </Popconfirm>
    )
  } else {
    primaryAction = (
      <Button
        className="update-primary-action"
        type="primary"
        icon={value.phase === 'up-to-date' ? <CheckCircleOutlined /> : <ReloadOutlined />}
        loading={busy === 'check' || value.phase === 'checking'}
        disabled={Boolean(busy) || !value.feedConfigured || value.phase === 'unsupported' || value.phase === 'installing'}
        onClick={() => void run('check', onCheck)}
      >
        {value.phase === 'checking' ? '检查中' : '检查更新'}
      </Button>
    )
  }

  return (
    <div className="update-settings">
      <div className="update-version-row">
        <div><strong>应用更新</strong><p className="settings-help">当前版本 {value.currentVersion}</p></div>
        <span className="update-phase" aria-live="polite">{phaseLabels[value.phase]}</span>
      </div>

      {value.phase === 'unconfigured' && <Alert type="info" showIcon title="配置更新源后可检查新版本" description="更新源应托管 latest-mac.yml 和对应 ZIP 更新包，并使用 HTTPS。" />}
      {value.phase === 'unsupported' && <Alert type="warning" showIcon title="仅安装版支持自动更新" description="请使用已安装的 Astra Desktop 应用检查和安装更新。" />}
      {value.phase === 'error' && <Alert type="error" showIcon title="更新未完成" description={value.error || '请稍后重试。'} />}
      {value.phase === 'available' && <Alert type="info" showIcon title={`发现版本 ${value.availableVersion || ''}`} description="更新包会在下载时校验完整性，安装前不会改动当前应用。" />}
      {value.phase === 'downloaded' && <Alert type="success" showIcon title={`版本 ${value.availableVersion || ''} 已准备安装`} description="点击“安装并重启”后自动替换应用并重新打开。" />}

      {value.phase === 'downloading' && (
        <div className="update-progress">
          <Progress percent={Math.round(value.progress?.percent || 0)} status="active" />
          <div className="update-progress-meta"><span>{formatBytes(value.progress?.transferred || 0)} / {formatBytes(value.progress?.total || 0)}</span><span>{formatBytes(value.progress?.bytesPerSecond || 0)}/s</span></div>
        </div>
      )}

      {value.releaseNotes && value.phase !== 'downloading' && <div className="update-release-notes">{value.releaseNotes}</div>}

      <div className="update-actions">{primaryAction}</div>
      {value.checkedAt && <p className="settings-help">上次检查：{new Date(value.checkedAt).toLocaleString('zh-CN')}</p>}

      <div className="update-feed">
        <label htmlFor="astra-update-feed">更新源地址</label>
        <Input
          className="update-feed-input"
          id="astra-update-feed"
          value={draftFeedUrl}
          placeholder="https://updates.example.com/astra"
          disabled={Boolean(busy)}
          onChange={(event) => setDraftFeedUrl(event.target.value)}
          onPressEnter={() => { if (draftFeedUrl.trim() !== feedUrl) void run('save', () => onSaveFeedUrl(draftFeedUrl), '更新源已保存') }}
        />
        <Button className="update-feed-save" icon={<SaveOutlined />} loading={busy === 'save'} disabled={Boolean(busy) || draftFeedUrl.trim() === feedUrl} onClick={() => void run('save', () => onSaveFeedUrl(draftFeedUrl), '更新源已保存')}>保存</Button>
        <p className="settings-help">留空可使用发布时内置的更新源。更新源地址只能使用 HTTPS，本机验收可使用 localhost。</p>
      </div>
    </div>
  )
}
