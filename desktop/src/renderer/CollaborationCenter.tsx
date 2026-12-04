import { useMemo, useState } from 'react'
import { App as AntApp, Alert, Button, Drawer, Empty, Tabs, Tag, Tooltip } from 'antd'
import { ArrowLeftOutlined, MessageOutlined, PlayCircleOutlined, ReadOutlined, ReloadOutlined, StopOutlined } from '@ant-design/icons'
import type { CollaborationTask, DesktopSnapshot } from '@shared/types'
import {
  canCancelCollaborationTask,
  canContinueCollaborationTask,
  canRetryCollaborationTask,
  collaborationStatusColors,
  collaborationStatusLabels,
  filterCollaborationTasks,
  type CollaborationFilter,
} from './collaboration-center-utils'

export function CollaborationCenter({
  snapshot,
  onBack,
  onOpenConversation,
  onRefresh,
}: {
  snapshot: DesktopSnapshot
  onBack: () => void
  onOpenConversation: (id: string) => void
  onRefresh: () => Promise<unknown>
}) {
  const { message } = AntApp.useApp()
  const [filter, setFilter] = useState<CollaborationFilter>('all')
  const [selectedId, setSelectedId] = useState('')
  const [busyId, setBusyId] = useState('')
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState('')
  const tasks = useMemo(() => [...(snapshot.collaborationTasks || [])].sort((a, b) => b.updatedAt.localeCompare(a.updatedAt)), [snapshot.collaborationTasks])
  const visibleTasks = useMemo(() => filterCollaborationTasks(tasks, filter), [filter, tasks])
  const selected = selectedId ? tasks.find((task) => task.id === selectedId) || null : null
  const count = (status: CollaborationTask['status']) => tasks.filter((task) => task.status === status).length
  const failedCount = count('failed') + count('interrupted')
  const titleFor = (id: string) => snapshot.conversations.find((conversation) => conversation.id === id)?.title || '已删除对话'

  const refresh = async () => {
    setRefreshing(true)
    setError('')
    try {
      await onRefresh()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setRefreshing(false)
    }
  }

  const run = async (task: CollaborationTask, action: 'cancel' | 'retry' | 'continue') => {
    if (busyId) return
    setBusyId(task.id)
    setError('')
    try {
      if (action === 'cancel') {
        await window.astraDesktop.cancelCollaborationTask(task.id)
        message.success('已请求取消协作任务')
      } else if (action === 'retry') {
        await window.astraDesktop.retryCollaborationTask(task.id)
        message.success('已重新派发任务')
      } else {
        await window.astraDesktop.continueCollaborationTask(task.id)
        setSelectedId('')
        onOpenConversation(task.originConversationId)
        return
      }
      await refresh()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyId('')
    }
  }

  return (
    <div className="collaboration-view">
      <header className="main-header import-header">
        <div className="header-title">
          <Button type="text" icon={<ArrowLeftOutlined />} aria-label="返回聊天" onClick={onBack} />
          <div><h1>协作中心</h1><div className="header-subtitle">来源 · 目标 · 队列 · 结果</div></div>
        </div>
        <div className="header-actions">
          <Button icon={<ReloadOutlined />} loading={refreshing} onClick={() => void refresh()}>刷新</Button>
        </div>
      </header>
      <div className="collaboration-scroll">
        <div className="collaboration-content">
          <section className="collaboration-summary" aria-label="协作概览">
            <div><span>排队</span><strong>{count('queued')}</strong></div>
            <div><span>运行中</span><strong>{count('running')}</strong></div>
            <div><span>已完成</span><strong>{count('completed')}</strong></div>
            <div><span>失败与停止</span><strong>{failedCount}</strong></div>
          </section>
          {error && <Alert className="collaboration-alert" type="error" showIcon title="协作操作失败" description={error} />}
          <Tabs
            activeKey={filter}
            onChange={(key) => setFilter(key as CollaborationFilter)}
            items={[
              { key: 'all', label: `全部 ${tasks.length}` },
              { key: 'queued', label: `排队 ${count('queued')}` },
              { key: 'running', label: `运行中 ${count('running')}` },
              { key: 'completed', label: `已完成 ${count('completed')}` },
              { key: 'failed', label: `失败与停止 ${failedCount}` },
            ]}
          />
          {visibleTasks.length === 0 ? (
            <Empty className="collaboration-empty" image={Empty.PRESENTED_IMAGE_SIMPLE} description={tasks.length === 0 ? '还没有协作任务' : '当前筛选下没有任务'} />
          ) : (
            <div className="collaboration-task-list" aria-label="协作任务列表">
              {visibleTasks.map((task) => (
                <section className="collaboration-task-row" key={task.id} data-task-id={task.id}>
                  <div className="collaboration-task-route">
                    <Button type="text" size="small" icon={<MessageOutlined />} onClick={() => onOpenConversation(task.originConversationId)} title={titleFor(task.originConversationId)}>
                      {titleFor(task.originConversationId)}
                    </Button>
                    <span>→</span>
                    <Button type="text" size="small" onClick={() => onOpenConversation(task.targetConversationId)} title={titleFor(task.targetConversationId)}>
                      {titleFor(task.targetConversationId)}
                    </Button>
                  </div>
                  <div className="collaboration-task-status">
                    <Tag color={collaborationStatusColors[task.status]}>{collaborationStatusLabels[task.status]}</Tag>
                    <time>{new Date(task.updatedAt).toLocaleString('zh-CN')}</time>
                  </div>
                  <Tooltip title={task.instruction}><div className="collaboration-task-instruction">{task.instruction}</div></Tooltip>
                  <div className="collaboration-task-actions">
                    <Button type="text" size="small" icon={<ReadOutlined />} aria-label={`查看结果 ${task.id}`} onClick={() => setSelectedId(task.id)}>结果</Button>
                    {canCancelCollaborationTask(task) && (
                      <Button type="text" size="small" danger icon={<StopOutlined />} loading={busyId === task.id} aria-label={`取消任务 ${task.id}`} onClick={() => void run(task, 'cancel')}>取消</Button>
                    )}
                    {canRetryCollaborationTask(task) && (
                      <Button type="text" size="small" icon={<ReloadOutlined />} loading={busyId === task.id} aria-label={`重试任务 ${task.id}`} onClick={() => void run(task, 'retry')}>重试</Button>
                    )}
                    {canContinueCollaborationTask(task) && (
                      <Button type="text" size="small" icon={<PlayCircleOutlined />} loading={busyId === task.id} aria-label={`让来源继续 ${task.id}`} onClick={() => void run(task, 'continue')}>让 A 继续</Button>
                    )}
                  </div>
                </section>
              ))}
            </div>
          )}
        </div>
      </div>

      <Drawer title="协作结果" open={Boolean(selected)} onClose={() => setSelectedId('')} size={520} className="collaboration-result-drawer">
        {selected && (
          <div className="collaboration-result-content">
            <div className="collaboration-result-status">
              <Tag color={collaborationStatusColors[selected.status]}>{collaborationStatusLabels[selected.status]}</Tag>
              <span>{selected.id}</span>
            </div>
            <div className="collaboration-result-route">
              <Button type="text" size="small" onClick={() => { setSelectedId(''); onOpenConversation(selected.originConversationId) }}>来源：{titleFor(selected.originConversationId)}</Button>
              <Button type="text" size="small" onClick={() => { setSelectedId(''); onOpenConversation(selected.targetConversationId) }}>目标：{titleFor(selected.targetConversationId)}</Button>
            </div>
            <section>
              <h3>原始指令</h3>
              <div className="collaboration-result-text">{selected.instruction}</div>
            </section>
            <section>
              <h3>{selected.error ? '失败原因' : '执行结果'}</h3>
              {selected.result || selected.error
                ? <div className="collaboration-result-text">{selected.error || selected.result}</div>
                : <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="结果尚未生成" />}
            </section>
            {canRetryCollaborationTask(selected) && <Button icon={<ReloadOutlined />} loading={busyId === selected.id} onClick={() => void run(selected, 'retry')}>重试任务</Button>}
            {canContinueCollaborationTask(selected) && <Button type="primary" icon={<PlayCircleOutlined />} loading={busyId === selected.id} onClick={() => void run(selected, 'continue')}>让 A 读取结果并继续</Button>}
          </div>
        )}
      </Drawer>
    </div>
  )
}
