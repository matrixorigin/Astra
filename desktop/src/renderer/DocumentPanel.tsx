import { Button, Tooltip } from 'antd'
import { CloseOutlined, DownloadOutlined, FileTextOutlined } from '@ant-design/icons'
import type { DocumentPreview } from '@shared/types'
import { MarkdownContent } from './MarkdownContent'
import type { LinkAction, LinkActionContext } from './links'

export function DocumentPanel({
  document,
  loading,
  error,
  onClose,
  onOpenLink,
  onLinkAction,
}: {
  document: DocumentPreview | null
  loading: boolean
  error: string
  onClose: () => void
  onOpenLink: (href: string) => void
  onLinkAction: (action: LinkAction, context: LinkActionContext) => void
}) {
  const directory = document?.path.replace(/[^/]+$/, '') || ''
  return (
    <section className="browser-panel document-panel" aria-label="文档预览">
      <div className="browser-toolbar">
        <FileTextOutlined className="document-icon" />
        <div className="document-heading">
          <strong title={document?.name}>{document?.name || '文档预览'}</strong>
          <span title={document?.path}>{document?.path || ''}</span>
        </div>
        {document && <Tooltip title="另存为"><Button type="text" size="small" icon={<DownloadOutlined />} aria-label="另存为" onClick={() => onLinkAction('save-as', { href: document.path, filePath: document.path })} /></Tooltip>}
        <Tooltip title="关闭文档预览">
          <Button type="text" size="small" icon={<CloseOutlined />} aria-label="关闭文档预览" onClick={onClose} />
        </Tooltip>
      </div>
      {error && <div className="browser-error" role="alert">{error}</div>}
      {loading ? (
        <div className="document-status" role="status">正在加载文档…</div>
      ) : document?.kind === 'markdown' ? (
        <div className="document-scroll">
          <MarkdownContent content={document.content} onOpenLink={(href) => onOpenLink(href)} baseDirectory={directory} onLinkAction={onLinkAction} />
        </div>
      ) : document ? (
        <pre className="document-scroll document-text">{document.content}</pre>
      ) : (
        <div className="document-status">请选择要预览的文档。</div>
      )}
      {document && <div className="document-caption">当前工作区文档{directory ? <span title={directory}> · {directory}</span> : null}</div>}
    </section>
  )
}
