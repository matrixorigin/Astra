import { useState } from 'react'
import { App as AntApp, Button, Drawer, Popconfirm } from 'antd'
import { CheckCircleFilled, CodeOutlined, DownOutlined, HistoryOutlined, RightOutlined, UndoOutlined } from '@ant-design/icons'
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
  onChanged,
}: {
  conversationId: string
  changeSet: WorkspaceChangeSet
  onChanged: () => void | Promise<void>
}) {
  const { message } = AntApp.useApp()
  const [expanded, setExpanded] = useState(false)
  const [reviewOpen, setReviewOpen] = useState(false)
  const [patch, setPatch] = useState('')
  const [busy, setBusy] = useState(false)
  const [actionError, setActionError] = useState('')
  const visibleFiles = expanded ? changeSet.files : changeSet.files.slice(0, 3)
  const hiddenCount = Math.max(0, changeSet.files.length - 3)
  const unavailable = Boolean(changeSet.unavailableReason)
  const undoUnavailable = Boolean(changeSet.undoUnavailableReason)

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

  const undo = async () => {
    setBusy(true)
    setActionError('')
    try {
      await window.astraDesktop.undoConversationChanges(conversationId, changeSet.messageId)
      message.success('已撤销本次任务的文件改动')
      await onChanged()
    } catch (error) {
      setActionError(actionErrorMessage(error))
    } finally {
      setBusy(false)
    }
  }

  const restoreCheckpoint = async () => {
    setBusy(true)
    setActionError('')
    try {
      await window.astraDesktop.restoreConversationCheckpoint(conversationId, changeSet.messageId)
      message.success('已恢复代码并创建检查点会话')
      await onChanged()
    } catch (error) {
      setActionError(actionErrorMessage(error))
    } finally {
      setBusy(false)
    }
  }

  return (
    <section className={`change-summary-card${changeSet.undoneAt ? ' is-undone' : ''}`} aria-label="任务文件改动摘要">
      <div className="change-summary-main">
        <div className="change-summary-icon">{changeSet.undoneAt ? <CheckCircleFilled /> : <CodeOutlined />}</div>
        <div className="change-summary-copy">
          <strong>{changeSet.undoneAt ? '已撤销本次任务改动' : `已编辑 ${changeSet.fileCount} 个文件`}</strong>
          <div className="change-summary-stats">
            <span className="change-summary-additions">+{changeSet.additions}</span>
            <span className="change-summary-deletions">−{changeSet.deletions}</span>
          </div>
        </div>
        <div className="change-summary-actions">
          {!changeSet.undoneAt && !unavailable && !undoUnavailable && (
            <>
              <Popconfirm
                title="恢复此检查点？"
                description="恢复任务开始前的代码，并创建回到原任务提问的新会话分支；如果后续又有改动，将拒绝恢复。"
                okText="恢复检查点"
                cancelText="取消"
                onConfirm={restoreCheckpoint}
              >
                <Button size="small" icon={<HistoryOutlined />} loading={busy}>检查点</Button>
              </Popconfirm>
              <Popconfirm
                title="撤销本次任务改动？"
                description="只会恢复这次任务修改的文件；如果任务完成后又有新改动，将拒绝撤销。"
                okText="撤销"
                cancelText="取消"
                okButtonProps={{ danger: true }}
                onConfirm={undo}
              >
                <Button size="small" icon={<UndoOutlined />} loading={busy}>撤销</Button>
              </Popconfirm>
            </>
          )}
          <Button type="primary" size="small" loading={busy} disabled={unavailable} onClick={() => void review()}>审阅</Button>
        </div>
      </div>
      {unavailable && <div className="change-summary-warning" role="status">{changeSet.unavailableReason}</div>}
      {!unavailable && undoUnavailable && <div className="change-summary-warning" role="status">{changeSet.undoUnavailableReason}</div>}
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
      <div className="change-summary-footer">由 AI 生成</div>
      <Drawer title="审阅改动" open={reviewOpen} onClose={() => setReviewOpen(false)} size="min(720px, 100vw)" className="change-review-drawer" styles={{ body: { padding: 16 } }}>
        <CodeBlock code={patch || '没有可显示的 Diff。'} language={patch ? 'diff' : ''} className="change-review-diff" />
      </Drawer>
    </section>
  )
}
