import { useMemo, useRef, useState } from 'react'
import {
  App as AntApp,
  Alert,
  Button,
  Col,
  Descriptions,
  Empty,
  Flex,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Row,
  Segmented,
  Select,
  Switch,
  Tag,
  Timeline,
  Tooltip,
} from 'antd'
import {
  ArrowLeftOutlined,
  DeleteOutlined,
  EditOutlined,
  MessageOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  StopOutlined,
} from '@ant-design/icons'
import type {
  DesktopSnapshot,
  ScheduledTask,
  ScheduledTaskInput,
  ScheduledTaskPatch,
  ScheduledTaskPermissionMode,
  ScheduledTaskRun,
  ScheduledTaskRunStatus,
  ScheduledTaskRunTrigger,
  ScheduledTaskSchedule,
} from '@shared/types'

const ACTIVE_RUN_STATUSES: ReadonlySet<ScheduledTaskRunStatus> = new Set([
  'queued',
  'running',
  'waiting_approval',
])

const WEEKDAYS = ['周日', '周一', '周二', '周三', '周四', '周五', '周六']

const RUN_STATUS_LABELS: Record<ScheduledTaskRunStatus, string> = {
  queued: '排队中',
  running: '运行中',
  waiting_approval: '等待审批',
  completed: '已完成',
  failed: '失败',
  interrupted: '已中断',
  skipped: '已跳过',
}

const RUN_TRIGGER_LABELS: Record<ScheduledTaskRunTrigger, string> = {
  scheduled: '计划触发',
  catch_up: '错过补跑',
  manual: '手动运行',
}

const APPROVAL_OUTCOME_LABELS = {
  allowed_once: '已允许本次执行',
  denied: '审批被拒绝',
  timed_out: '审批超时',
}

const PERMISSION_LABELS: Record<ScheduledTaskPermissionMode, string> = {
  plan: '只读规划（plan）',
  deny: '禁止工具（deny）',
  prompt: '每次询问（prompt）',
  auto: '风险时询问（auto）',
}

const PERMISSION_DESCRIPTIONS: Record<ScheduledTaskPermissionMode, string> = {
  plan: '只允许读取和调查，不修改文件。',
  deny: '仅对话，不允许调用任何工具；运行会被跳过。',
  prompt: '工具执行前请求批准；无人处理时审批可能超时。',
  auto: '仅对潜在风险操作请求批准，其余操作自动允许。',
}

const TIME_PATTERN = /^(?:[01]\d|2[0-3]):[0-5]\d$/

type ScheduleKind = ScheduledTaskSchedule['kind']

interface ScheduledTaskFormValues {
  name: string
  prompt: string
  workspaceId: string
  model: string
  reasoningEffort?: string
  permissionMode: ScheduledTaskPermissionMode
  scheduleKind: ScheduleKind
  dailyTime: string
  weeklyDay: number
  weeklyTime: string
  everyMinutes: number | null
}

function isActiveRun(run: ScheduledTaskRun): boolean {
  return ACTIVE_RUN_STATUSES.has(run.status)
}

function isScheduledPermissionMode(value: string): value is ScheduledTaskPermissionMode {
  return value === 'plan' || value === 'deny' || value === 'prompt' || value === 'auto'
}

function formatTime(value?: string): string {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.getTime())
    ? '时间未知'
    : date.toLocaleString('zh-CN', {
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
      })
}

function timestamp(value: string): number {
  const parsed = Date.parse(value)
  return Number.isNaN(parsed) ? 0 : parsed
}

function describeSchedule(schedule: ScheduledTaskSchedule): string {
  if (schedule.kind === 'daily') return `每天 ${schedule.time}（本地时间）`
  if (schedule.kind === 'weekly') return `每${WEEKDAYS[schedule.dayOfWeek]} ${schedule.time}（本地时间）`
  return `每 ${schedule.everyMinutes} 分钟；锚点 ${formatTime(schedule.anchorAt)}`
}

function workspaceName(snapshot: DesktopSnapshot, workspaceId: string): string {
  return snapshot.workspaces.find((workspace) => workspace.id === workspaceId)?.name || '已移除工作区'
}

function runStatusColor(status: ScheduledTaskRunStatus): string {
  if (status === 'completed') return 'success'
  if (status === 'failed') return 'error'
  if (status === 'running') return 'processing'
  if (status === 'waiting_approval' || status === 'skipped') return 'warning'
  return 'default'
}

function taskState(task: ScheduledTask, activeRun?: ScheduledTaskRun): { label: string; color: string } {
  if (activeRun) return { label: RUN_STATUS_LABELS[activeRun.status], color: runStatusColor(activeRun.status) }
  if (task.lastError) return { label: '最近失败', color: 'error' }
  return { label: task.enabled ? '已启用' : '已停用', color: task.enabled ? 'success' : 'default' }
}

function buildSchedule(values: ScheduledTaskFormValues, task: ScheduledTask | null): ScheduledTaskSchedule {
  if (values.scheduleKind === 'daily') return { kind: 'daily', time: values.dailyTime }
  if (values.scheduleKind === 'weekly') {
    return { kind: 'weekly', dayOfWeek: values.weeklyDay, time: values.weeklyTime }
  }
  if (typeof values.everyMinutes !== 'number') {
    throw new Error('请输入有效的执行间隔。')
  }
  return {
    kind: 'interval',
    everyMinutes: values.everyMinutes,
    anchorAt: task?.schedule.kind === 'interval' ? task.schedule.anchorAt : new Date().toISOString(),
  }
}

function ScheduledTaskEditor({
  snapshot,
  task,
  defaultWorkspaceId,
  hasActiveRun,
  onRefreshSnapshot,
  onClose,
  onSaved,
}: {
  snapshot: DesktopSnapshot
  task: ScheduledTask | null
  defaultWorkspaceId: string
  hasActiveRun: boolean
  onRefreshSnapshot: () => Promise<unknown>
  onClose: () => void
  onSaved: (task: ScheduledTask, created: boolean) => void
}) {
  const { message } = AntApp.useApp()
  const [form] = Form.useForm<ScheduledTaskFormValues>()
  const [submitting, setSubmitting] = useState(false)
  const [submitError, setSubmitError] = useState('')
  const submitLock = useRef(false)

  const defaultModel = snapshot.models.some((model) => model.name === snapshot.settings.model)
    ? snapshot.settings.model
    : snapshot.models[0]?.name || ''
  const initialModel = task?.model || defaultModel
  const defaultPermission = isScheduledPermissionMode(snapshot.settings.permissionMode)
    ? snapshot.settings.permissionMode
    : 'prompt'
  const initialValues: ScheduledTaskFormValues = {
    name: task?.name || '',
    prompt: task?.prompt || '',
    workspaceId: task?.workspaceId || defaultWorkspaceId,
    model: initialModel,
    reasoningEffort: task?.reasoningEffort,
    permissionMode: task?.permissionMode || defaultPermission,
    scheduleKind: task?.schedule.kind || 'daily',
    dailyTime: task?.schedule.kind === 'daily' ? task.schedule.time : '09:00',
    weeklyDay: task?.schedule.kind === 'weekly' ? task.schedule.dayOfWeek : 1,
    weeklyTime: task?.schedule.kind === 'weekly' ? task.schedule.time : '09:00',
    everyMinutes: task?.schedule.kind === 'interval' ? task.schedule.everyMinutes : 60,
  }
  const modelOptions = snapshot.models.map((model) => ({
    value: model.name,
    label: model.name,
    title: model.description,
  }))
  if (task && !modelOptions.some((option) => option.value === task.model)) {
    modelOptions.unshift({ value: task.model, label: `${task.model}（已保存）`, title: '该模型未出现在当前模型列表中' })
  }

  const submit = async (values: ScheduledTaskFormValues) => {
    if (submitLock.current) return
    submitLock.current = true
    setSubmitting(true)
    setSubmitError('')
    const input: ScheduledTaskInput = {
      name: values.name.trim(),
      prompt: values.prompt,
      workspaceId: values.workspaceId,
      model: values.model,
      reasoningEffort: values.reasoningEffort?.trim() || undefined,
      permissionMode: values.permissionMode,
      schedule: buildSchedule(values, task),
    }

    const patch: ScheduledTaskPatch = input

    try {
      const saved = task
        ? await window.astraDesktop.updateScheduledTask(task.id, patch)
        : await window.astraDesktop.createScheduledTask(input)
      try {
        await onRefreshSnapshot()
      } catch {
        message.warning('任务已保存，但快照刷新失败，请手动同步')
      }
      message.success(task ? '计划任务已更新' : '计划任务已创建')
      onSaved(saved, !task)
    } catch (cause) {
      setSubmitError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      submitLock.current = false
      setSubmitting(false)
    }
  }

  return (
    <Modal
      open
      title={task ? '编辑计划任务' : '新建计划任务'}
      className="scheduled-editor-modal"
      width={720}
      okText={task ? '保存修改' : '创建任务'}
      cancelText="取消"
      onOk={() => form.submit()}
      onCancel={() => { if (!submitting) onClose() }}
      confirmLoading={submitting}
      okButtonProps={{ disabled: submitting || hasActiveRun }}
      cancelButtonProps={{ disabled: submitting }}
      mask={{ closable: !submitting }}
      keyboard={!submitting}
      destroyOnHidden
    >
      {hasActiveRun && (
        <Alert
          className="scheduled-editor-alert"
          type="warning"
          showIcon
          title="任务运行中，执行字段已锁定"
          description="请等待本次运行完成，或先取消运行，再修改任务。"
        />
      )}
      {snapshot.models.length === 0 && (
        <Alert
          className="scheduled-editor-alert"
          type="warning"
          showIcon
          title="尚未检测到可用模型"
          description="请先在 Astra 设置中确认模型可用，然后返回重试。"
        />
      )}
      <Form
        form={form}
        className="scheduled-editor-form"
        layout="vertical"
        initialValues={initialValues}
        requiredMark="optional"
        disabled={submitting || hasActiveRun}
        scrollToFirstError
        onFinish={submit}
      >
        <Form.Item
          name="name"
          label="任务名称"
          htmlFor="scheduled-task-name"
          rules={[
            { required: true, whitespace: true, message: '请输入任务名称' },
            { max: 120, message: '任务名称不能超过 120 个字符' },
          ]}
        >
          <Input id="scheduled-task-name" aria-label="任务名称" placeholder="例如：每日检查项目回归" maxLength={120} />
        </Form.Item>

        <Form.Item
          name="prompt"
          label="任务指令"
          htmlFor="scheduled-task-prompt"
          rules={[
            { required: true, whitespace: true, message: '请输入任务指令' },
            { max: 8000, message: '任务指令不能超过 8000 个字符' },
          ]}
        >
          <Input.TextArea
            id="scheduled-task-prompt"
            aria-label="任务指令"
            placeholder="描述每次运行时希望 Astra 完成的工作、范围和输出要求。"
            rows={5}
            maxLength={8000}
            showCount
          />
        </Form.Item>

        <Row gutter={[16, 16]}>
          <Col xs={24} md={12}>
            <Form.Item
              name="workspaceId"
              label="工作区"
              htmlFor="scheduled-task-workspace"
              rules={[{ required: true, message: '请选择工作区' }]}
            >
              <Select
                id="scheduled-task-workspace"
                aria-label="任务工作区"
                placeholder="选择工作区"
                options={snapshot.workspaces.map((workspace) => ({
                  value: workspace.id,
                  label: `${workspace.name}${workspace.available === false ? '（不可用）' : ''}`,
                }))}
              />
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item
              name="model"
              label="模型"
              htmlFor="scheduled-task-model"
              rules={[{ required: true, message: '请选择模型' }]}
            >
              <Select
                id="scheduled-task-model"
                aria-label="任务模型"
                placeholder="选择模型"
                showSearch={{ optionFilterProp: 'label' }}
                loading={snapshot.models.length === 0}
                options={modelOptions}
                onChange={() => form.setFieldValue('reasoningEffort', undefined)}
              />
            </Form.Item>
          </Col>
        </Row>

        <Row gutter={[16, 0]}>
          <Col xs={24} md={12}>
            <Form.Item noStyle shouldUpdate={(previous, current) => previous.model !== current.model || previous.reasoningEffort !== current.reasoningEffort}>
              {({ getFieldValue }) => {
                const selectedModel = snapshot.models.find((model) => model.name === getFieldValue('model'))
                const currentEffort = getFieldValue('reasoningEffort') as string | undefined
                const options = (selectedModel?.reasoningEfforts || []).map((effort) => ({ value: effort, label: effort }))
                if (currentEffort && !options.some((option) => option.value === currentEffort)) {
                  options.unshift({ value: currentEffort, label: `${currentEffort}（已保存）` })
                }
                return (
                  <Form.Item name="reasoningEffort" label="推理强度（可选）" htmlFor="scheduled-task-reasoning">
                    <Select
                      id="scheduled-task-reasoning"
                      aria-label="任务推理强度，可选"
                      placeholder="模型默认"
                      allowClear
                      disabled={!currentEffort && (!selectedModel || selectedModel.reasoningEfforts.length === 0)}
                      options={options}
                    />
                  </Form.Item>
                )
              }}
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item
              name="permissionMode"
              label="工具权限"
              htmlFor="scheduled-task-permission"
              rules={[{ required: true, message: '请选择工具权限' }]}
            >
              <Select
                id="scheduled-task-permission"
                aria-label="任务工具权限"
                options={Object.entries(PERMISSION_LABELS).map(([value, label]) => ({ value, label }))}
              />
            </Form.Item>
            <Form.Item noStyle shouldUpdate={(previous, current) => previous.permissionMode !== current.permissionMode}>
              {({ getFieldValue }) => (
                <div className="scheduled-permission-help">
                  {PERMISSION_DESCRIPTIONS[getFieldValue('permissionMode') as ScheduledTaskPermissionMode]}
                </div>
              )}
            </Form.Item>
          </Col>
        </Row>

        <Form.Item name="scheduleKind" label="重复频率" htmlFor="scheduled-task-schedule-kind">
          <Segmented
            id="scheduled-task-schedule-kind"
            aria-label="计划任务重复频率"
            block
            options={[
              { value: 'daily', label: '每天' },
              { value: 'weekly', label: '每周' },
              { value: 'interval', label: '按间隔' },
            ]}
          />
        </Form.Item>

        <Form.Item noStyle shouldUpdate={(previous, current) => previous.scheduleKind !== current.scheduleKind}>
          {({ getFieldValue }) => {
            const kind = getFieldValue('scheduleKind') as ScheduleKind
            if (kind === 'daily') {
              return (
                <Form.Item
                  key="daily"
                  name="dailyTime"
                  label="每天执行时间（本地时间）"
                  htmlFor="scheduled-daily-time"
                  rules={[
                    { required: true, message: '请选择执行时间' },
                    { pattern: TIME_PATTERN, message: '请输入有效的 HH:mm 时间' },
                  ]}
                >
                  <Input id="scheduled-daily-time" aria-label="每天执行时间" type="time" />
                </Form.Item>
              )
            }
            if (kind === 'weekly') {
              return (
                <Row gutter={[16, 0]} key="weekly">
                  <Col xs={24} md={12}>
                    <Form.Item
                      name="weeklyDay"
                      label="每周执行日"
                      htmlFor="scheduled-weekly-day"
                      rules={[{ required: true, type: 'number', min: 0, max: 6, message: '请选择每周执行日' }]}
                    >
                      <Select
                        id="scheduled-weekly-day"
                        aria-label="每周执行日"
                        options={WEEKDAYS.map((label, value) => ({ value, label }))}
                      />
                    </Form.Item>
                  </Col>
                  <Col xs={24} md={12}>
                    <Form.Item
                      name="weeklyTime"
                      label="每周执行时间（本地时间）"
                      htmlFor="scheduled-weekly-time"
                      rules={[
                        { required: true, message: '请选择执行时间' },
                        { pattern: TIME_PATTERN, message: '请输入有效的 HH:mm 时间' },
                      ]}
                    >
                      <Input id="scheduled-weekly-time" aria-label="每周执行时间" type="time" />
                    </Form.Item>
                  </Col>
                </Row>
              )
            }
            return (
              <Form.Item
                key="interval"
                name="everyMinutes"
                label="执行间隔（分钟）"
                htmlFor="scheduled-interval-minutes"
                extra="以创建或首次设置间隔的时间为锚点；修改间隔不会重置已有锚点。"
                rules={[
                  { required: true, type: 'number', min: 5, max: 10080, message: '请输入 5–10080 之间的整数' },
                  {
                    validator: (_, value) => Number.isInteger(value)
                      ? Promise.resolve()
                      : Promise.reject(new Error('执行间隔必须是整数')),
                  },
                ]}
              >
                <InputNumber
                  id="scheduled-interval-minutes"
                  aria-label="执行间隔分钟数"
                  min={5}
                  max={10080}
                  step={1}
                  precision={0}
                  changeOnWheel={false}
                  suffix="分钟"
                  className="scheduled-interval-input"
                />
              </Form.Item>
            )
          }}
        </Form.Item>

        {submitError && (
          <Alert className="scheduled-editor-error" type="error" showIcon title="保存失败" description={submitError} />
        )}
      </Form>
    </Modal>
  )
}

export function ScheduledTasksCenter({
  snapshot,
  onBack,
  onRefreshSnapshot,
}: {
  snapshot: DesktopSnapshot
  onBack: () => void
  onRefreshSnapshot: () => Promise<unknown>
}) {
  const { message } = AntApp.useApp()
  const [workspaceFilter, setWorkspaceFilter] = useState(snapshot.settings.activeWorkspaceId || 'all')
  const [selectedId, setSelectedId] = useState('')
  const [busyKey, setBusyKey] = useState('')
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState('')
  const [editor, setEditor] = useState<{ task: ScheduledTask | null; workspaceId: string } | null>(null)

  const tasks = useMemo(
    () => [...(snapshot.scheduledTasks || [])].sort((a, b) => timestamp(b.updatedAt) - timestamp(a.updatedAt)),
    [snapshot.scheduledTasks],
  )
  const runs = useMemo(
    () => [...(snapshot.scheduledRuns || [])].sort((a, b) => timestamp(b.createdAt) - timestamp(a.createdAt)),
    [snapshot.scheduledRuns],
  )
  const activeRunByTask = useMemo(() => {
    const result = new Map<string, ScheduledTaskRun>()
    for (const run of runs) {
      if (isActiveRun(run) && !result.has(run.taskId)) result.set(run.taskId, run)
    }
    return result
  }, [runs])
  const latestRunByTask = useMemo(() => {
    const result = new Map<string, ScheduledTaskRun>()
    for (const run of runs) {
      if (!result.has(run.taskId)) result.set(run.taskId, run)
    }
    return result
  }, [runs])

  const visibleTasks = useMemo(
    () => workspaceFilter === 'all' ? tasks : tasks.filter((task) => task.workspaceId === workspaceFilter),
    [tasks, workspaceFilter],
  )
  const selected = visibleTasks.find((task) => task.id === selectedId) || visibleTasks[0] || null
  const selectedRuns = selected ? runs.filter((run) => run.taskId === selected.id) : []
  const selectedActiveRun = selected ? activeRunByTask.get(selected.id) : undefined
  const selectedLatestRun = selected ? latestRunByTask.get(selected.id) : undefined
  const selectedState = selected ? taskState(selected, selectedActiveRun) : null
  const enabledCount = visibleTasks.filter((task) => task.enabled).length
  const runningCount = visibleTasks.filter((task) => activeRunByTask.has(task.id)).length
  const failedCount = visibleTasks.filter((task) => Boolean(task.lastError)).length
  const hasAnyActiveRun = activeRunByTask.size > 0
  const preferredWorkspaceId = workspaceFilter === 'all' ? snapshot.settings.activeWorkspaceId : workspaceFilter
  const defaultWorkspaceId = snapshot.workspaces.some((workspace) => workspace.id === preferredWorkspaceId)
    ? preferredWorkspaceId
    : snapshot.workspaces[0]?.id || ''

  const syncSnapshot = async () => {
    if (busyKey) return
    setRefreshing(true)
    setError('')
    try {
      await onRefreshSnapshot()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setRefreshing(false)
    }
  }

  const performAction = async (key: string, successMessage: string, action: () => Promise<unknown>): Promise<boolean> => {
    if (busyKey) return false
    setBusyKey(key)
    setError('')
    try {
      await action()
      await onRefreshSnapshot()
      message.success(successMessage)
      return true
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
      return false
    } finally {
      setBusyKey('')
    }
  }

  const openEditor = (task: ScheduledTask | null) => {
    if (busyKey) return
    setEditor({ task, workspaceId: defaultWorkspaceId })
  }

  const openConversation = async (run: ScheduledTaskRun) => {
    if (!run.conversationId || busyKey) return
    setBusyKey(`conversation:${run.id}`)
    setError('')
    try {
      await window.astraDesktop.selectConversation(run.conversationId)
      message.success('已打开运行会话')
      onBack()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyKey('')
    }
  }

  return (
    <section className="scheduled-tasks-center" aria-label="计划任务中心">
      <header className="scheduled-header">
        <Flex className="scheduled-header-title" align="center" gap="middle" wrap="wrap">
          <Button type="text" icon={<ArrowLeftOutlined />} aria-label="返回聊天" onClick={onBack} className="scheduled-back-button" />
          <div className="scheduled-header-copy">
            <h1>计划任务</h1>
            <div className="scheduled-header-subtitle">定时执行 · 运行历史 · 权限与模型</div>
          </div>
        </Flex>
        <Flex className="scheduled-header-actions" align="center" gap="small" wrap="wrap">
          <Select
            aria-label="按工作区筛选计划任务"
            className="scheduled-workspace-filter"
            value={workspaceFilter}
            onChange={setWorkspaceFilter}
            options={[
              { value: 'all', label: '全部工作区' },
              ...snapshot.workspaces.map((workspace) => ({ value: workspace.id, label: workspace.name })),
            ]}
          />
          <Button
            icon={<ReloadOutlined />}
            aria-label="同步计划任务快照"
            loading={refreshing}
            disabled={Boolean(busyKey)}
            onClick={() => void syncSnapshot()}
          >同步快照</Button>
          <Button
            type="primary"
            icon={<PlusOutlined />}
            disabled={Boolean(busyKey)}
            onClick={() => openEditor(null)}
          >新建任务</Button>
        </Flex>
      </header>

      <div className="scheduled-scroll">
        <div className="scheduled-content">
          <Alert
            className="scheduled-notice"
            type="info"
            showIcon
            title="计划任务仅在 Astra Desktop 运行时执行"
            description="最近 24 小时内错过的多次计划会合并为一次补跑；更早的错过会跳过。"
          />

          {error && <Alert className="scheduled-alert" type="error" showIcon title="计划任务操作失败" description={error} />}

          <Row className="scheduled-summary" gutter={[12, 12]}>
            <Col xs={24} sm={8}>
              <div className="scheduled-summary-item"><span>已启用</span><strong>{enabledCount}</strong></div>
            </Col>
            <Col xs={24} sm={8}>
              <div className="scheduled-summary-item"><span>运行中</span><strong>{runningCount}</strong></div>
            </Col>
            <Col xs={24} sm={8}>
              <div className="scheduled-summary-item"><span>最近失败</span><strong>{failedCount}</strong></div>
            </Col>
          </Row>

          {visibleTasks.length === 0 ? (
            <Empty
              className="scheduled-empty"
              image={Empty.PRESENTED_IMAGE_SIMPLE}
              description={tasks.length === 0 ? '还没有计划任务' : '当前工作区没有计划任务'}
            >
              {tasks.length === 0 ? (
                <Button type="primary" icon={<PlusOutlined />} onClick={() => openEditor(null)}>创建第一个任务</Button>
              ) : (
                <Button onClick={() => setWorkspaceFilter('all')}>查看全部工作区</Button>
              )}
            </Empty>
          ) : (
            <Row className="scheduled-layout" gutter={[18, 18]} align="top">
              <Col xs={24} lg={9}>
                <div className="scheduled-task-list" role="list" aria-label="计划任务列表">
                  {visibleTasks.map((task) => {
                    const activeRun = activeRunByTask.get(task.id)
                    const latestRun = latestRunByTask.get(task.id)
                    const state = taskState(task, activeRun)
                    const isSelected = selected?.id === task.id
                    return (
                      <div className="scheduled-task-row" role="listitem" key={task.id} data-task-id={task.id}>
                        <Row gutter={[12, 0]} align="middle">
                          <Col xs={24} lg={18}>
                            <button
                              type="button"
                              className={`scheduled-task-select${isSelected ? ' scheduled-is-selected' : ''}`}
                              aria-label={`查看计划任务 ${task.name}`}
                              aria-pressed={isSelected}
                              onClick={() => { setSelectedId(task.id); setError('') }}
                            >
                              <span className="scheduled-task-row-heading">
                                <strong className="scheduled-task-name">{task.name}</strong>
                                <Tag color={state.color}>{state.label}</Tag>
                              </span>
                              <span className="scheduled-task-workspace">{workspaceName(snapshot, task.workspaceId)}</span>
                              <span className="scheduled-task-meta">
                                下次运行：{task.enabled ? formatTime(task.nextRunAt) : '已停用'}
                              </span>
                              <span className="scheduled-task-meta">
                                最近运行：{formatTime(task.lastRunAt)}{latestRun ? ` · ${RUN_STATUS_LABELS[latestRun.status]}` : ''}
                              </span>
                              {task.lastError && <span className="scheduled-task-error">{task.lastError}</span>}
                            </button>
                          </Col>
                          <Col xs={24} lg={6}>
                            <div className="scheduled-task-toggle">
                              <Switch
                                className="scheduled-switch"
                                aria-label={`${task.enabled ? '停用' : '启用'}计划任务 ${task.name}`}
                                checked={task.enabled}
                                loading={busyKey === `enabled:${task.id}`}
                                disabled={Boolean(busyKey)}
                                onChange={(enabled) => void performAction(
                                  `enabled:${task.id}`,
                                  enabled ? '计划任务已启用' : '计划任务已停用',
                                  () => window.astraDesktop.setScheduledTaskEnabled(task.id, enabled),
                                )}
                              />
                              <span className="scheduled-task-toggle-label">{task.enabled ? '已启用' : '已停用'}</span>
                            </div>
                          </Col>
                        </Row>
                      </div>
                    )
                  })}
                </div>
              </Col>

              {selected && selectedState && (
                <Col xs={24} lg={15}>
                  <article className="scheduled-detail" aria-labelledby={`scheduled-task-title-${selected.id}`}>
                    <header className="scheduled-detail-header">
                      <div className="scheduled-detail-heading">
                        <div className="scheduled-detail-kicker">
                          {workspaceName(snapshot, selected.workspaceId)} · {selected.id}
                        </div>
                        <h2 id={`scheduled-task-title-${selected.id}`}>{selected.name}</h2>
                        <Flex className="scheduled-detail-state" align="center" gap="small" wrap="wrap">
                          <Tag color={selectedState.color}>{selectedState.label}</Tag>
                          {selectedLatestRun && (
                            <span className="scheduled-detail-last-run">
                              最近运行：{formatTime(selectedLatestRun.createdAt)} · {RUN_STATUS_LABELS[selectedLatestRun.status]}
                            </span>
                          )}
                        </Flex>
                      </div>
                      <div className="scheduled-detail-toggle">
                        <Switch
                          className="scheduled-switch"
                          aria-label={`${selected.enabled ? '停用' : '启用'}当前计划任务`}
                          checked={selected.enabled}
                          loading={busyKey === `enabled:${selected.id}`}
                          disabled={Boolean(busyKey)}
                          onChange={(enabled) => void performAction(
                            `enabled:${selected.id}`,
                            enabled ? '计划任务已启用' : '计划任务已停用',
                            () => window.astraDesktop.setScheduledTaskEnabled(selected.id, enabled),
                          )}
                        />
                        <span>{selected.enabled ? '已启用' : '已停用'}</span>
                      </div>
                    </header>

                    <Flex className="scheduled-detail-actions" align="center" gap="small" wrap="wrap">
                      <Button
                        icon={<PlayCircleOutlined />}
                        aria-label={`立即运行计划任务 ${selected.name}`}
                        loading={busyKey === `run:${selected.id}`}
                        disabled={Boolean(busyKey) || hasAnyActiveRun}
                        onClick={() => void performAction(
                          `run:${selected.id}`,
                          '已加入立即运行队列',
                          () => window.astraDesktop.runScheduledTaskNow(selected.id),
                        )}
                      >立即运行</Button>
                      <Button
                        icon={<EditOutlined />}
                        disabled={Boolean(busyKey) || Boolean(selectedActiveRun)}
                        onClick={() => openEditor(selected)}
                      >编辑</Button>
                      <Tooltip title={selectedActiveRun ? '请先取消运行，再删除任务' : '永久删除任务及其运行历史'}>
                        <span className="scheduled-tooltip-target">
                          <Popconfirm
                            title="删除计划任务？"
                            description={`将永久删除“${selected.name}”及其运行历史，且无法恢复。`}
                            okText="删除"
                            cancelText="取消"
                            disabled={Boolean(selectedActiveRun) || Boolean(busyKey)}
                            okButtonProps={{ danger: true, loading: busyKey === `delete:${selected.id}` }}
                            onConfirm={() => void performAction(
                              `delete:${selected.id}`,
                              '计划任务已删除',
                              () => window.astraDesktop.deleteScheduledTask(selected.id),
                            )}
                          >
                            <Button
                              type="text"
                              danger
                              icon={<DeleteOutlined />}
                              aria-label={`删除计划任务 ${selected.name}`}
                              disabled={Boolean(selectedActiveRun) || Boolean(busyKey)}
                            >删除</Button>
                          </Popconfirm>
                        </span>
                      </Tooltip>
                      {selectedActiveRun && (
                        <Button
                          type="text"
                          danger
                          icon={<StopOutlined />}
                          aria-label={`取消计划任务 ${selected.name} 的当前运行`}
                          loading={busyKey === `cancel:${selectedActiveRun.id}`}
                          disabled={Boolean(busyKey)}
                          onClick={() => void performAction(
                            `cancel:${selectedActiveRun.id}`,
                            '已请求取消当前运行',
                            () => window.astraDesktop.cancelScheduledRun(selectedActiveRun.id),
                          )}
                        >取消运行</Button>
                      )}
                    </Flex>

                    {hasAnyActiveRun && !selectedActiveRun && (
                      <Alert
                        className="scheduled-active-run-note"
                        type="info"
                        showIcon
                        title="已有计划任务正在运行"
                        description="调度器一次只执行一个任务；当前运行结束后即可立即运行此任务。"
                      />
                    )}
                    {selected.lastError && (
                      <Alert
                        className="scheduled-task-error-alert"
                        type="error"
                        showIcon
                        title="最近一次运行失败"
                        description={selected.lastError}
                      />
                    )}

                    <section className="scheduled-detail-section" aria-labelledby={`scheduled-prompt-title-${selected.id}`}>
                      <div className="scheduled-section-heading">
                        <h3 id={`scheduled-prompt-title-${selected.id}`}>任务指令</h3>
                      </div>
                      <div className="scheduled-prompt">{selected.prompt}</div>
                    </section>

                    <Descriptions
                      className="scheduled-descriptions"
                      column={{ xs: 1, sm: 1, md: 2 }}
                      size="small"
                      items={[
                        { key: 'workspace', label: '工作区', children: workspaceName(snapshot, selected.workspaceId) },
                        {
                          key: 'next-run',
                          label: '下次运行',
                          children: selected.enabled ? formatTime(selected.nextRunAt) : `已停用（原计划 ${formatTime(selected.nextRunAt)}）`,
                        },
                        { key: 'last-run', label: '最近运行', children: formatTime(selected.lastRunAt) },
                        { key: 'schedule', label: '计划', children: describeSchedule(selected.schedule) },
                        { key: 'model', label: '模型', children: selected.model },
                        { key: 'reasoning', label: '推理强度', children: selected.reasoningEffort || '模型默认' },
                        { key: 'permission', label: '工具权限', children: PERMISSION_LABELS[selected.permissionMode] },
                        { key: 'created', label: '创建时间', children: formatTime(selected.createdAt) },
                        { key: 'updated', label: '更新时间', children: formatTime(selected.updatedAt) },
                      ]}
                    />

                    <section className="scheduled-detail-section scheduled-history" aria-labelledby={`scheduled-history-title-${selected.id}`}>
                      <div className="scheduled-section-heading">
                        <h3 id={`scheduled-history-title-${selected.id}`}>运行历史</h3>
                        <span>{selectedRuns.length} 条记录</span>
                      </div>
                      {selectedRuns.length === 0 ? (
                        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="还没有运行记录" />
                      ) : (
                        <Timeline
                          className="scheduled-timeline"
                          items={selectedRuns.map((run) => ({
                            key: run.id,
                            title: <time dateTime={run.createdAt}>{formatTime(run.createdAt)}</time>,
                            content: (
                              <article className="scheduled-run" aria-label={`${RUN_TRIGGER_LABELS[run.trigger]}，${RUN_STATUS_LABELS[run.status]}`}>
                                <div className="scheduled-run-heading">
                                  <div className="scheduled-run-title">
                                    <strong>{RUN_TRIGGER_LABELS[run.trigger]}</strong>
                                    <Tag color={runStatusColor(run.status)}>{RUN_STATUS_LABELS[run.status]}</Tag>
                                  </div>
                                  <span className="scheduled-run-id">{run.id}</span>
                                </div>
                                <dl className="scheduled-run-facts">
                                  <div>
                                    <dt>计划时间</dt>
                                    <dd>{run.scheduledFor ? formatTime(run.scheduledFor) : '立即执行'}</dd>
                                  </div>
                                  <div>
                                    <dt>开始 / 结束</dt>
                                    <dd>{formatTime(run.startedAt)} / {formatTime(run.finishedAt)}</dd>
                                  </div>
                                  <div>
                                    <dt>执行配置</dt>
                                    <dd>
                                      {run.model}{run.reasoningEffort ? ` · ${run.reasoningEffort}` : ''} · {PERMISSION_LABELS[run.permissionMode]}
                                    </dd>
                                  </div>
                                  {Boolean(run.missedCount && run.missedCount > 1) && (
                                    <div><dt>错过合并</dt><dd>已合并 {run.missedCount} 次错过</dd></div>
                                  )}
                                  {run.approvalOutcome && (
                                    <div><dt>审批结果</dt><dd>{APPROVAL_OUTCOME_LABELS[run.approvalOutcome]}</dd></div>
                                  )}
                                </dl>
                                {run.summary && (
                                  <div className="scheduled-run-summary">
                                    <strong>运行摘要</strong>
                                    <p>{run.summary}</p>
                                  </div>
                                )}
                                {run.error && (
                                  <Alert
                                    className="scheduled-run-error"
                                    type="error"
                                    showIcon
                                    title="运行错误"
                                    description={run.error}
                                  />
                                )}
                                <Flex className="scheduled-run-actions" align="center" gap="small" wrap="wrap">
                                  {run.conversationId && (
                                    <Button
                                      type="text"
                                      icon={<MessageOutlined />}
                                      aria-label={`打开计划任务 ${selected.name} 的运行会话`}
                                      loading={busyKey === `conversation:${run.id}`}
                                      disabled={Boolean(busyKey)}
                                      onClick={() => void openConversation(run)}
                                    >打开会话</Button>
                                  )}
                                  {isActiveRun(run) && (
                                    <Button
                                      type="text"
                                      danger
                                      icon={<StopOutlined />}
                                      aria-label={`取消运行 ${run.id}`}
                                      loading={busyKey === `cancel:${run.id}`}
                                      disabled={Boolean(busyKey)}
                                      onClick={() => void performAction(
                                        `cancel:${run.id}`,
                                        '已请求取消当前运行',
                                        () => window.astraDesktop.cancelScheduledRun(run.id),
                                      )}
                                    >取消运行</Button>
                                  )}
                                </Flex>
                              </article>
                            ),
                          }))}
                        />
                      )}
                    </section>
                  </article>
                </Col>
              )}
            </Row>
          )}
        </div>
      </div>

      {editor && (
        <ScheduledTaskEditor
          key={editor.task?.id || 'new'}
          snapshot={snapshot}
          task={editor.task}
          defaultWorkspaceId={editor.workspaceId}
          hasActiveRun={Boolean(editor.task && activeRunByTask.has(editor.task.id))}
          onRefreshSnapshot={onRefreshSnapshot}
          onClose={() => setEditor(null)}
          onSaved={(saved, created) => {
            if (created) setWorkspaceFilter(saved.workspaceId)
            setSelectedId(saved.id)
            setEditor(null)
          }}
        />
      )}
    </section>
  )
}
