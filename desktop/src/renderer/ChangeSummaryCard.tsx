import { useState } from 'react'
import { Button, Drawer } from 'antd'
import { CheckCircleFilled, CodeOutlined, DownOutlined, RightOutlined } from '@ant-design/icons'
import type { WorkspaceChangeSet } from '@shared/types'
import { CodeBlock } from './CodeBlock'

function actionErrorMessage(error: unknown): string {
  const text = error instanceof Error ? error.message : String(error)
  const separator = ': Error: '
  const index = text.lastIndexOf(separator)
  return index >= 0 ? text.slice(index + separator.length) : text
}

export function ChangeSummaryCard({
  conversationId,
  changeSet,
}: {
  conversationId: string
  changeSet: WorkspaceChangeSet
}) {
  const [expanded, setExpanded] = useState(false)
  const [reviewOpen, setReviewOpen] = useState(false)
  const [patch, setPatch] = useState('')
  const [busy, setBusy] = useState(false)
  const [actionError, setActionError] = useState('')
  const visibleFiles = expanded ? changeSet.files : changeSet.files.slice(0, 3)
  const hiddenCount = Math.max(0, changeSet.files.length - 3)
  const unavailable = Boolean(changeSet.unavailableReason)

  const review = async () => {
    setBusy(true)
    setActionError('')
    try {
      const result = await window.astraDesktop.reviewConversationChanges(conversationId, changeSet.messageId)
      setPatch(result.patch)
      setReviewOpen(true)
    } catch (error) {
      setActionError(actionErrorMessage(error))
    } finally {
      setBusy(false)
    }
  }

  return (
    <section className={`change-summary-card${changeSet.undoneAt ? ' is-undone' : ''}`} aria-label="任务期间的工作区变化">
      <div className="change-summary-main">
        <div className="change-summary-icon">{changeSet.undoneAt ? <CheckCircleFilled /> : <CodeOutlined />}</div>
        <div className="change-summary-copy">
          <strong>{changeSet.undoneAt ? '历史记录已撤销' : `任务期间有 ${changeSet.fileCount} 个文件变化`}</strong>
          <div className="change-summary-stats">
            <span className="change-summary-additions">+{changeSet.additions}</span>
            <span className="change-summary-deletions">−{changeSet.deletions}</span>
          </div>
        </div>
        <div className="change-summary-actions">
          <Button type="primary" size="small" loading={busy} disabled={unavailable} onClick={() => void review()}>审阅</Button>
        </div>
      </div>
      {unavailable && <div className="change-summary-warning" role="status">{changeSet.unavailableReason}</div>}
      {actionError && <div className="change-summary-warning" role="alert">{actionError}</div>}
      {changeSet.files.length > 0 && (
        <div className="change-summary-files" aria-label="改动文件列表">
          {visibleFiles.map((file) => (
            <div className="change-summary-file" key={`${file.status}:${file.previousPath || ''}:${file.path}`} title={file.path}>
              <span className="change-summary-path">{file.path}</span>
              <span className="change-summary-file-stats">
                <span className="change-summary-additions">+{file.additions}</span>
                <span className="change-summary-deletions">−{file.deletions}</span>
              </span>
            </div>
          ))}
          {hiddenCount > 0 && (
            <button type="button" className="change-summary-more" onClick={() => setExpanded((current) => !current)} aria-expanded={expanded}>
              {expanded ? <RightOutlined /> : <DownOutlined />}
              {expanded ? '收起文件列表' : `再显示 ${hiddenCount} 个文件`}
            </button>
          )}
        </div>
      )}
      <div className="change-summary-footer">包含任务运行期间工作区内的全部变化。</div>
      <Drawer title="审阅改动" open={reviewOpen} onClose={() => setReviewOpen(false)} size="min(720px, 100vw)" className="change-review-drawer" styles={{ body: { padding: 16 } }}>
        <CodeBlock code={patch || '没有可显示的 Diff。'} language={patch ? 'diff' : ''} className="change-review-diff" />
      </Drawer>
    </section>
  )
}
