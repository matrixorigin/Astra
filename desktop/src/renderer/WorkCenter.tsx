import { useCallback, useEffect, useMemo, useState } from 'react'
import { App as AntApp, Alert, Button, Descriptions, Empty, Input, Modal, Progress, Select, Tag, Timeline, Tooltip } from 'antd'
import {
  ArrowLeftOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  CloseOutlined,
  FileTextOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
} from '@ant-design/icons'
import type { DesktopSnapshot } from '@shared/types'
import {
  canContinueWork,
  filterWorks,
  workProgress,
  workStatusColors,
  workStatusLabels,
  workTaskStatusColors,
  workTaskStatusLabels,
} from './work-center-utils'

function formatTime(value?: string): string {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? '时间未知' : date.toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' })
}

export function WorkCenter({
  snapshot,
  onBack,
  onRefreshSnapshot,
}: {
  snapshot: DesktopSnapshot
  onBack: () => void
  onRefreshSnapshot: () => Promise<unknown>
}) {
  const { message } = AntApp.useApp()
  const works = snapshot.works || []
  const [workspaceFilter, setWorkspaceFilter] = useState(snapshot.settings.activeWorkspaceId || 'all')
  const [selectedId, setSelectedId] = useState('')
  const [creatorOpen, setCreatorOpen] = useState(false)
  const [goal, setGoal] = useState('')
  const [doneWhen, setDoneWhen] = useState<string[]>([''])
  const [createWorkspaceId, setCreateWorkspaceId] = useState(snapshot.settings.activeWorkspaceId)
  const [continueText, setContinueText] = useState('')
  const [busyKey, setBusyKey] = useState('')
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState('')
  const [createError, setCreateError] = useState('')

  const visibleWorks = useMemo(() => filterWorks(works, workspaceFilter), [works, workspaceFilter])
  const selected = visibleWorks.find((work) => work.id === selectedId) || visibleWorks[0] || null
  const workspaceName = (id: string) => snapshot.workspaces.find((workspace) => workspace.id === id)?.name || '已移除工作区'
  const runningCount = visibleWorks.filter((work) => work.status === 'running').length
  const completedCount = visibleWorks.filter((work) => work.status === 'completed' || work.status === 'ready_for_review').length
  const blockedCount = visibleWorks.filter((work) => work.status === 'failed' || work.status === 'blocked').length

  useEffect(() => {
    if (!selectedId && visibleWorks[0]) setSelectedId(visibleWorks[0].id)
  }, [selectedId, visibleWorks])

  const openCreator = () => {
    setGoal('')
    setDoneWhen([''])
    setCreateWorkspaceId(workspaceFilter === 'all' ? snapshot.settings.activeWorkspaceId : workspaceFilter)
    setCreateError('')
    setCreatorOpen(true)
  }

  const resetCreator = () => {
    setCreatorOpen(false)
    setGoal('')
    setDoneWhen([''])
    setCreateError('')
  }

  const submitCreate = async () => {
    const normalizedGoal = goal.trim()
    if (!normalizedGoal || busyKey) return
    setBusyKey('create')
    setCreateError('')
    try {
      const work = await window.astraDesktop.startWork({
        workspaceId: createWorkspaceId,
        goal: normalizedGoal,
        doneWhen: doneWhen.map((item) => item.trim()).filter(Boolean),
      })
      setWorkspaceFilter(work.workspaceId)
      setSelectedId(work.id)
      resetCreator()
      await onRefreshSnapshot()
      message.success('Work 已创建')
    } catch (cause) {
      setCreateError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyKey('')
    }
  }

  const syncSelected = useCallback(async (silent = false) => {
    if (!selected || busyKey) return
    setRefreshing(true)
    if (!silent) setError('')
    try {
      await window.astraDesktop.refreshWork(selected.id)
      await onRefreshSnapshot()
    } catch (cause) {
      if (!silent) setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setRefreshing(false)
    }
  }, [busyKey, onRefreshSnapshot, selected])

  useEffect(() => {
    if (selected?.status !== 'running' && selected?.activity !== 'working') return
    const timer = window.setInterval(() => void syncSelected(true), 10_000)
    return () => window.clearInterval(timer)
  }, [selected?.id, selected?.status, syncSelected])

  const submitContinue = async () => {
    if (!selected || !continueText.trim() || busyKey || !canContinueWork(selected)) return
    setBusyKey(`continue:${selected.id}`)
    setError('')
    try {
      await window.astraDesktop.continueWork({ id: selected.id, message: continueText.trim() })
      setContinueText('')
      await onRefreshSnapshot()
      message.success('已继续 Work')
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyKey('')
    }
  }

  const timelineItems = (selected?.tasks || []).map((task) => ({
    key: task.id,
    color: workTaskStatusColors[task.status],
    title: <div className="work-task-title"><strong>{task.title}</strong><Tag color={workTaskStatusColors[task.status]}>{workTaskStatusLabels[task.status]}</Tag></div>,
    content: (
      <div className="work-task-content">
        {task.detail && <p>{task.detail}</p>}
        {task.dependsOn && task.dependsOn.length > 0 && <small>依赖：{task.dependsOn.join('、')}</small>}
      </div>
    ),
  }))

  return (
    <div className="work-view">
      <header className="main-header import-header">
        <div className="header-title">
          <Button type="text" icon={<ArrowLeftOutlined />} aria-label="返回聊天" onClick={onBack} />
          <div><h1>目标与任务</h1><div className="header-subtitle">持久目标 · 验收条件 · Task Graph · 产物</div></div>
        </div>
        <div className="header-actions">
          <Select
            aria-label="筛选工作区"
            value={workspaceFilter}
            onChange={setWorkspaceFilter}
            options={[{ value: 'all', label: '全部工作区' }, ...snapshot.workspaces.map((workspace) => ({ value: workspace.id, label: workspace.name }))]}
            className="work-workspace-filter"
          />
          <Button icon={<ReloadOutlined />} loading={refreshing} disabled={!selected} onClick={() => void syncSelected()}>同步状态</Button>
          <Button type="primary" icon={<PlusOutlined />} onClick={openCreator}>新建目标</Button>
        </div>
      </header>

      <div className="work-scroll">
        <div className="work-content">
          <section className="work-summary" aria-label="Work 概览">
            <div><span>运行中</span><strong>{runningCount}</strong></div>
            <div><span>已完成</span><strong>{completedCount}</strong></div>
            <div><span>阻塞与失败</span><strong>{blockedCount}</strong></div>
            <div><span>当前视图</span><strong>{visibleWorks.length}</strong></div>
          </section>

          {error && <Alert className="work-alert" type="error" showIcon title="Work 操作失败" description={error} />}

          {visibleWorks.length === 0 ? (
            <Empty className="work-empty" image={Empty.PRESENTED_IMAGE_SIMPLE} description="还没有持久目标">
              <Button type="primary" icon={<PlusOutlined />} onClick={openCreator}>创建第一个目标</Button>
            </Empty>
          ) : (
            <div className="work-layout">
              <aside className="work-list" aria-label="Work 列表">
                {visibleWorks.map((work) => {
                  const progress = workProgress(work.tasks)
                  return (
                    <button
                      type="button"
                      key={work.id}
                      className={`work-row ${selected?.id === work.id ? 'active' : ''}`}
                      aria-pressed={selected?.id === work.id}
                      onClick={() => { setSelectedId(work.id); setContinueText(''); setError('') }}
                    >
                      <span className="work-row-heading">
                        <strong>{work.goal}</strong>
                        <Tag color={workStatusColors[work.status]}>{workStatusLabels[work.status]}</Tag>
                      </span>
                      <span className="work-row-meta">{workspaceName(work.workspaceId)} · {formatTime(work.updatedAt)}</span>
                      <span className="work-row-progress"><Progress percent={progress} size="small" showInfo={false} /></span>
                    </button>
                  )
                })}
              </aside>

              {selected && (
                <article className="work-detail" data-work-id={selected.id}>
                  <header className="work-detail-header">
                    <div>
                      <div className="work-detail-kicker">{workspaceName(selected.workspaceId)} · {selected.id}</div>
                      <h2>{selected.goal}</h2>
                    </div>
                    <Tag color={workStatusColors[selected.status]}>{workStatusLabels[selected.status]}</Tag>
                  </header>

                  {selected.summary && <Alert type="info" showIcon title="状态原因" description={selected.summary} />}
                  {selected.error && <Alert type="error" showIcon title="最近错误" description={selected.error} />}
                  {selected.activity === 'working' && <p>本地 CLI 正在运行。</p>}
                  {selected.processNote && <Alert type="warning" showIcon title="本地进程" description={selected.processNote} />}

                  <section className="work-detail-section">
                    <div className="work-section-heading"><h3>任务进度</h3><span>{selected.tasks.filter((task) => task.status === 'completed').length}/{selected.tasks.length}</span></div>
                    <Progress
                      percent={workProgress(selected.tasks)}
                      status={selected.status === 'failed' ? 'exception' : selected.status === 'completed' ? 'success' : undefined}
                    />
                  </section>

                  <Descriptions
                    className="work-descriptions"
                    column={1}
                    size="small"
                    items={[
                      { key: 'branch', label: '分支', children: selected.branch || '—' },
                      { key: 'delivery', label: '交付状态', children: selected.deliveryStatus || '—' },
                      { key: 'created', label: '创建时间', children: formatTime(selected.createdAt) },
                      { key: 'updated', label: '更新时间', children: formatTime(selected.updatedAt) },
                      { key: 'synced', label: '最近同步', children: formatTime(selected.lastSyncedAt) },
                    ]}
                  />

                  <section className="work-detail-section">
                    <div className="work-section-heading"><h3>验收条件</h3><span>{selected.satisfiedCriteria ?? 0}/{selected.totalCriteria ?? selected.doneWhen.length}</span></div>
                    {selected.doneWhen.length > 0 ? (
                      <ul className="work-criteria">
                        {selected.doneWhen.map((criterion, index) => <li key={`${index}:${criterion}`}><CheckCircleOutlined /><span>{criterion}</span></li>)}
                      </ul>
                    ) : <p className="work-muted">创建目标时没有填写验收条件。</p>}
                  </section>

                  <section className="work-detail-section">
                    <div className="work-section-heading"><h3>Task Graph</h3><span>{selected.tasks.length}</span></div>
                    {selected.tasks.length > 0 ? <Timeline className="work-timeline" items={timelineItems} /> : <p className="work-muted">Astra 尚未返回任务图。</p>}
                  </section>

                  <section className="work-detail-section">
                    <div className="work-section-heading"><h3>产物</h3><span>{selected.artifacts.length}</span></div>
                    {selected.artifacts.length > 0 ? (
                      <ul className="work-artifacts">
                        {selected.artifacts.map((artifact) => (
                          <li key={artifact.id}>
                            <FileTextOutlined />
                            <div><strong>{artifact.name}</strong>{artifact.path && <small>{artifact.path}</small>}</div>
                          </li>
                        ))}
                      </ul>
                    ) : <p className="work-muted">暂无可展示的产物。</p>}
                  </section>

                  <section className="work-continue">
                    <div className="work-section-heading"><h3>继续任务</h3><span>{canContinueWork(selected) ? '可补充约束或纠偏' : '任务运行中'}</span></div>
                    <Input.TextArea
                      aria-label="继续 Work 的说明"
                      value={continueText}
                      onChange={(event) => setContinueText(event.target.value)}
                      placeholder={canContinueWork(selected) ? '例如：优先修复登录回归，并补充测试。' : '请等待当前 Work 完成或进入阻塞状态。'}
                      rows={3}
                      disabled={!canContinueWork(selected) || Boolean(busyKey)}
                    />
                    <Button
                      type="primary"
                      icon={<PlayCircleOutlined />}
                      loading={busyKey === `continue:${selected.id}`}
                      disabled={!canContinueWork(selected) || !continueText.trim() || Boolean(busyKey)}
                      onClick={() => void submitContinue()}
                    >继续 Work</Button>
                  </section>
                </article>
              )}
            </div>
          )}
        </div>
      </div>

      <Modal
        title="新建持久目标"
        open={creatorOpen}
        onOk={() => void submitCreate()}
        onCancel={() => { if (!busyKey) resetCreator() }}
        okText="创建并启动"
        cancelText="取消"
        confirmLoading={busyKey === 'create'}
        okButtonProps={{ disabled: !goal.trim() || Boolean(busyKey) }}
        mask={{ closable: !busyKey }}
        keyboard={!busyKey}
        destroyOnHidden
        className="work-creator-modal"
      >
        <div className="work-creator">
          <label htmlFor="work-goal">目标</label>
          <Input.TextArea
            id="work-goal"
            aria-label="Work 目标"
            value={goal}
            onChange={(event) => setGoal(event.target.value)}
            placeholder="描述希望最终达成的结果，例如：完成登录改造并通过全部回归测试。"
            rows={4}
            maxLength={4000}
            disabled={Boolean(busyKey)}
          />
          <label htmlFor="work-workspace">工作区</label>
          <Select
            id="work-workspace"
            aria-label="Work 工作区"
            value={createWorkspaceId}
            onChange={setCreateWorkspaceId}
            options={snapshot.workspaces.map((workspace) => ({ value: workspace.id, label: workspace.name }))}
            disabled={Boolean(busyKey)}
          />
          <div className="work-criteria-heading"><span>验收条件</span><Button type="text" size="small" icon={<PlusOutlined />} disabled={Boolean(busyKey)} onClick={() => setDoneWhen((items) => [...items, ''])}>添加条件</Button></div>
          <div className="work-criteria-editor">
            {doneWhen.map((criterion, index) => (
              <div className="work-criterion-input" key={index}>
                <Input
                  aria-label={`验收条件 ${index + 1}`}
                  value={criterion}
                  onChange={(event) => setDoneWhen((items) => items.map((item, itemIndex) => itemIndex === index ? event.target.value : item))}
                  placeholder={`例如：${index === 0 ? '所有测试通过' : index === 1 ? '完成 390px 窄屏验收' : '填写可验证的完成标准'}`}
                  maxLength={500}
                  disabled={Boolean(busyKey)}
                />
                <Tooltip title="删除条件">
                  <Button type="text" size="small" danger icon={<CloseOutlined />} aria-label={`删除验收条件 ${index + 1}`} disabled={doneWhen.length === 1 || Boolean(busyKey)} onClick={() => setDoneWhen((items) => items.filter((_, itemIndex) => itemIndex !== index))} />
                </Tooltip>
              </div>
            ))}
          </div>
          <div className="work-creator-note"><ClockCircleOutlined /> Work 由 Astra CLI 持续执行，可跨会话保留；桌面端负责展示和继续。</div>
          {createError && <Alert type="error" showIcon title="创建失败" description={createError} />}
        </div>
      </Modal>
    </div>
  )
}
