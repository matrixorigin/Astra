import type { DesktopSnapshot, PermissionMode, ScheduledTask } from '@shared/types'

export interface TurnExecutionContext {
  model: string
  permissionMode: PermissionMode
  reasoningEffort?: string
  scheduledTaskId?: string
  scheduledRunId?: string
}

export function resolveTurnExecutionContext(
  settings: DesktopSnapshot['settings'],
  execution?: TurnExecutionContext,
): TurnExecutionContext {
  return execution || {
    model: settings.model,
    permissionMode: settings.permissionMode,
    reasoningEffort: settings.reasoningEffort,
  }
}

export function scheduledTaskExecution(task: ScheduledTask, runId: string): TurnExecutionContext {
  return {
    model: task.model,
    permissionMode: task.permissionMode,
    reasoningEffort: task.reasoningEffort,
    scheduledTaskId: task.id,
    scheduledRunId: runId,
  }
}
