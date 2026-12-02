import type { WorkRecord, WorkStatus, WorkTaskStatus } from '@shared/types'

export const workStatusLabels: Record<WorkStatus, string> = {
  running: '运行中',
  waiting: '等待输入',
  paused: '已暂停',
  ready_for_review: '待审阅',
  completed: '已完成',
  failed: '失败',
  blocked: '阻塞',
  unknown: '未知',
}

export const workStatusColors: Record<WorkStatus, string> = {
  running: 'processing',
  waiting: 'warning',
  paused: 'warning',
  ready_for_review: 'success',
  completed: 'success',
  failed: 'error',
  blocked: 'warning',
  unknown: 'default',
}

export const workTaskStatusLabels: Record<WorkTaskStatus, string> = {
  pending: '待处理',
  running: '运行中',
  paused: '已暂停',
  completed: '已完成',
  failed: '失败',
  blocked: '阻塞',
  cancelled: '已取消',
  unknown: '未知',
}

export const workTaskStatusColors: Record<WorkTaskStatus, string> = {
  pending: 'default',
  running: 'processing',
  paused: 'warning',
  completed: 'success',
  failed: 'error',
  blocked: 'warning',
  cancelled: 'default',
  unknown: 'default',
}

export function workProgress(tasks: WorkRecord['tasks']): number {
  if (tasks.length === 0) return 0
  const completed = tasks.filter((task) => task.status === 'completed').length
  return Math.round(completed / tasks.length * 100)
}

export function filterWorks(works: WorkRecord[], workspaceId: string): WorkRecord[] {
  return works
    .filter((work) => workspaceId === 'all' || work.workspaceId === workspaceId)
    .sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
}

export function canContinueWork(work: WorkRecord): boolean {
  return work.activity !== 'working' && work.status !== 'running'
}
