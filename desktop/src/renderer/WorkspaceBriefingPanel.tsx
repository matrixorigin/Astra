import { useCallback, useEffect, useRef, useState } from 'react'
import { Alert, Button, Empty, Skeleton, Tooltip } from 'antd'
import { BranchesOutlined, CheckCircleOutlined, ClockCircleOutlined, ReloadOutlined } from '@ant-design/icons'
import type { WorkspaceBriefing, WorkspaceBriefingItem } from '@shared/types'

function BriefingItems({ items, empty }: { items: WorkspaceBriefingItem[]; empty: string }) {
  if (items.length === 0) return <div className="briefing-empty">{empty}</div>
  return (
    <ul className="briefing-items">
      {items.map((item) => (
        <li key={item.conversationId}>
          <strong>{item.title}</strong>
          <span>{item.summary}</span>
          <time>{new Date(item.updatedAt).toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' })}</time>
        </li>
      ))}
    </ul>
  )
}

export function WorkspaceBriefingPanel({ workspaceId, compact = false }: { workspaceId: string; compact?: boolean }) {
  const [briefing, setBriefing] = useState<WorkspaceBriefing | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const requestRef = useRef(0)

  const load = useCallback(async () => {
    const request = ++requestRef.current
    setLoading(true)
    setError('')
    try {
      const value = await window.astraDesktop.getWorkspaceBriefing(workspaceId)
      if (request === requestRef.current) setBriefing(value)
    } catch (cause) {
      if (request === requestRef.current) setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      if (request === requestRef.current) setLoading(false)
    }
  }, [workspaceId])

  useEffect(() => {
    setBriefing(null)
    void load()
    return () => { requestRef.current += 1 }
  }, [load])

  return (
    <section className={`workspace-briefing ${compact ? 'is-compact' : ''}`} aria-label="工作区简报">
      <div className="briefing-heading">
        <div><strong>工作区简报</strong>{briefing && <span>{new Date(briefing.generatedAt).toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })} 更新</span>}</div>
        <Tooltip title="刷新实时项目状态"><Button type="text" size="small" icon={<ReloadOutlined />} loading={loading} aria-label="刷新工作区简报" onClick={() => void load()} /></Tooltip>
      </div>
      {loading && !briefing ? <Skeleton active paragraph={{ rows: 5 }} /> : error && !briefing ? (
        <Alert type="error" showIcon title="无法读取工作区简报" description={error} action={<Button size="small" onClick={() => void load()}>重试</Button>} />
      ) : briefing ? (
        <div className="briefing-body">
          {error && <Alert type="error" showIcon title="刷新失败，显示上一次简报" description={error} />}
          <section className="briefing-section">
            <h3><CheckCircleOutlined />长期记忆<span>{briefing.memories.length}</span></h3>
            {briefing.memories.length ? (
              <ul className="briefing-memory-list">{briefing.memories.slice(0, compact ? 3 : 20).map((memory) => <li key={memory.id}>{memory.content}</li>)}</ul>
            ) : <div className="briefing-empty">暂无已启用记忆</div>}
          </section>
          <section className="briefing-section">
            <h3><CheckCircleOutlined />最近完成<span>{briefing.recentCompleted.length}</span></h3>
            <BriefingItems items={briefing.recentCompleted.slice(0, compact ? 2 : 4)} empty="暂无完成记录" />
          </section>
          <section className="briefing-section">
            <h3><ClockCircleOutlined />未解决<span>{briefing.unresolved.length}</span></h3>
            <BriefingItems items={briefing.unresolved.slice(0, compact ? 2 : 4)} empty="暂无未解决问题" />
          </section>
          <section className="briefing-section">
            <h3><BranchesOutlined />项目状态<span>{briefing.project.changeCount} 项变更</span></h3>
            <div className="briefing-project-meta">
              <span>{briefing.project.isGit ? briefing.project.branch : '非 Git 工作区'}</span>
              <span>{briefing.project.testCommands.length} 个检查命令</span>
            </div>
            {briefing.project.changes.length ? (
              <ul className="briefing-change-list">{briefing.project.changes.slice(0, compact ? 4 : 30).map((change) => (
                <li key={`${change.status}-${change.path}`}><code>{change.status}</code><span>{change.path}</span></li>
              ))}</ul>
            ) : <div className="briefing-empty">暂无未提交变更</div>}
            {briefing.project.changesTruncated && <div className="briefing-truncated">仅显示前 {briefing.project.changes.length} 项</div>}
          </section>
        </div>
      ) : <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无工作区简报" />}
    </section>
  )
}
