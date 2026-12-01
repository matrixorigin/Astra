import { useState } from 'react'
import { Button, Popconfirm, Tag, Timeline, Tooltip } from 'antd'
import {
  BranchesOutlined,
  CheckCircleFilled,
  ClockCircleFilled,
  CloseCircleFilled,
  DownOutlined,
  HistoryOutlined,
  LoadingOutlined,
  PlayCircleOutlined,
  RollbackOutlined,
  StopOutlined,
  UpOutlined,
} from '@ant-design/icons'
import type { TaskCheckpoint } from '@shared/types'

const kindLabels: Record<TaskCheckpoint['kind'], string> = {
  turn_started: '任务开始',
  step_completed: '步骤完成',
  turn_completed: '任务完成',
  turn_failed: '任务失败',
  turn_interrupted: '任务中断',
  manual: '手动保存',
}

const statusLabels: Record<TaskCheckpoint['status'], string> = {
  running: '进行中',
  completed: '已完成',
  failed: '失败',
  interrupted: '已中断',
}

const statusColors: Record<TaskCheckpoint['status'], string> = {
  running: 'blue',
  completed: 'green',
  failed: 'red',
  interrupted: 'orange',
}

function StatusIcon({ status }: { status: TaskCheckpoint['status'] }) {
  if (status === 'running') return <LoadingOutlined spin />
  if (status === 'completed') return <CheckCircleFilled />
  if (status === 'failed') return <CloseCircleFilled />
  if (status === 'interrupted') return <StopOutlined />
  return <ClockCircleFilled />
}

function formatTime(value: string): string {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return value
  return date.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit' })
}

export function TaskCheckpointCard({
  checkpoints,
  busy,
  onResume,
  onBranch,
  onRestoreAndResume,
}: {
  checkpoints: TaskCheckpoint[]
  busy: boolean
  onResume: (checkpoint: TaskCheckpoint) => void
  onBranch: (checkpoint: TaskCheckpoint) => void
  onRestoreAndResume: (checkpoint: TaskCheckpoint) => void
}) {
  const [expanded, setExpanded] = useState(false)
  if (checkpoints.length === 0) return null
  const visible = expanded ? checkpoints : checkpoints.slice(0, 3)
  const hiddenCount = Math.max(0, checkpoints.length - visible.length)
  const items = visible.map((checkpoint) => ({
    key: checkpoint.id,
    color: statusColors[checkpoint.status],
    dot: <StatusIcon status={checkpoint.status} />,
    content: (
      <div className="task-checkpoint-item" data-checkpoint-id={checkpoint.id}>
        <div className="task-checkpoint-copy">
          <div className="task-checkpoint-heading">
            <strong title={checkpoint.label}>{checkpoint.label}</strong>
            <Tag color={statusColors[checkpoint.status]} variant="outlined" icon={<StatusIcon status={checkpoint.status} />}>
              {statusLabels[checkpoint.status]}
            </Tag>
          </div>
          <div className="task-checkpoint-meta">
            <span>{kindLabels[checkpoint.kind]}</span>
            <span>{formatTime(checkpoint.createdAt)}</span>
            {checkpoint.fileCount !== undefined && <span>{checkpoint.fileCount} 个文件</span>}
            {checkpoint.additions !== undefined && <span className="task-checkpoint-additions">+{checkpoint.additions}</span>}
            {checkpoint.deletions !== undefined && <span className="task-checkpoint-deletions">−{checkpoint.deletions}</span>}
            {checkpoint.resumedAt && <span>已续跑</span>}
          </div>
          {checkpoint.unavailableReason && <div className="task-checkpoint-warning">{checkpoint.unavailableReason}</div>}
        </div>
        <div className="task-checkpoint-actions">
          <Tooltip title="保留当前文件，从这个检查点继续">
            <Button size="small" type="primary" icon={<PlayCircleOutlined />} disabled={busy || checkpoint.status === 'running'} onClick={() => onResume(checkpoint)}>
              继续
            </Button>
          </Tooltip>
          <Tooltip title="复制这个检查点之前的对话，创建独立分支">
            <Button size="small" icon={<BranchesOutlined />} disabled={busy || checkpoint.status === 'running'} onClick={() => onBranch(checkpoint)}>
              分支
            </Button>
          </Tooltip>
          <Tooltip title={checkpoint.workspaceTree ? '恢复这个检查点的文件状态，然后继续' : checkpoint.unavailableReason || '没有可恢复的文件快照'}>
            <Popconfirm
              title="恢复文件并继续？"
              description="会用检查点时的文件覆盖这个工作区内的后续改动；工作区外的文件不会修改。"
              okText="恢复并继续"
              cancelText="取消"
              okButtonProps={{ danger: true }}
              classNames={{ root: 'task-checkpoint-restore-confirm' }}
              disabled={busy || !checkpoint.workspaceTree || checkpoint.status === 'running'}
              onConfirm={() => onRestoreAndResume(checkpoint)}
            >
              <Button size="small" danger icon={<RollbackOutlined />} disabled={busy || !checkpoint.workspaceTree || checkpoint.status === 'running'}>
                恢复文件
              </Button>
            </Popconfirm>
          </Tooltip>
        </div>
      </div>
    ),
  }))

  return (
    <section className="task-checkpoint-card" aria-label="任务检查点">
      <div className="task-checkpoint-header">
        <HistoryOutlined />
        <strong>任务检查点</strong>
        <span>{checkpoints.length}</span>
        <Tooltip title={expanded ? '收起较早检查点' : '显示全部检查点'}>
          <Button
            type="text"
            size="small"
            icon={expanded ? <UpOutlined /> : <DownOutlined />}
            aria-label={expanded ? '收起任务检查点' : '展开任务检查点'}
            aria-expanded={expanded}
            onClick={() => setExpanded((current) => !current)}
          />
        </Tooltip>
      </div>
      <Timeline
        className="task-checkpoint-timeline"
        items={items}
        styles={{ item: { paddingBottom: 12 }, itemRail: { borderColor: 'var(--color-border)' } }}
      />
      {hiddenCount > 0 && (
        <button type="button" className="task-checkpoint-more" onClick={() => setExpanded(true)}>
          再显示 {hiddenCount} 个检查点
        </button>
      )}
    </section>
  )
}
