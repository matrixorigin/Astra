import { Alert, Button, Tag } from 'antd'
import { FolderOpenOutlined, FolderOutlined, ReloadOutlined, SettingOutlined } from '@ant-design/icons'
import type { DocumentsAccessStatus, FileAccessSnapshot } from '@shared/types'

const statusLabels: Record<DocumentsAccessStatus, string> = {
  unknown: '尚未检查',
  granted: '已允许',
  denied: '未允许',
  unavailable: '无法确认',
}

const statusColors: Record<DocumentsAccessStatus, string> = {
  unknown: 'default',
  granted: 'success',
  denied: 'warning',
  unavailable: 'error',
}

export function FileAccessControl({
  value,
  busy,
  guide = false,
  onRequest,
  onOpenSettings,
  onDismiss,
}: {
  value: FileAccessSnapshot
  busy: boolean
  guide?: boolean
  onRequest: () => void
  onOpenSettings: () => void
  onDismiss?: () => void
}) {
  const requestLabel = value.documents === 'unknown'
    ? '允许文稿访问'
    : value.documents === 'unavailable'
      ? '重试检查'
      : '重新检查'
  return (
    <div className={`file-access-control ${guide ? 'is-guide' : ''}`}>
      <div className="file-access-summary">
        <FolderOutlined />
        <div className="file-access-copy">
          <strong>文稿文件夹</strong>
          <span>用于打开和编辑文稿中的项目，不需要完全磁盘访问。</span>
        </div>
        <Tag color={statusColors[value.documents]}>{statusLabels[value.documents]}</Tag>
      </div>
      {value.documents === 'denied' && (
        <Alert
          type="warning"
          showIcon
          title="文稿访问尚未开启"
          description="在系统设置的“隐私与安全性 → 文件与文件夹”中开启 Astra Desktop 的“文稿文件夹”，然后重新检查。"
        />
      )}
      {value.documents === 'unavailable' && (
        <Alert type="error" showIcon title="无法检查文稿目录" description="请确认 macOS 的文稿目录可用，或从系统设置检查文件访问权限。" />
      )}
      {guide && value.documents === 'unknown' && (
        <p className="settings-help">点击“允许文稿访问”后，在 macOS 弹窗中选择“允许”。系统会保存这次选择。</p>
      )}
      {value.documents === 'granted' && <p className="settings-help">本次启动已验证可以访问文稿文件夹。</p>}
      <div className="file-access-actions">
        {onDismiss && <Button type="text" className="file-access-dismiss" disabled={busy} onClick={onDismiss}>稍后设置</Button>}
        <Button icon={<SettingOutlined />} disabled={busy} onClick={onOpenSettings}>系统设置</Button>
        <Button
          type={value.documents === 'granted' ? 'default' : 'primary'}
          icon={value.documents === 'unknown' ? <FolderOpenOutlined /> : <ReloadOutlined />}
          loading={busy}
          onClick={onRequest}
        >
          {requestLabel}
        </Button>
      </div>
    </div>
  )
}
