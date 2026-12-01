import { describe, expect, it } from 'vitest'
import { resolveTurnExecutionContext, scheduledTaskExecution } from '../src/main/turn-execution'
import type { DesktopSnapshot, ScheduledTask } from '../src/shared/types'

const settings: DesktopSnapshot['settings'] = {
  model: 'global-model',
  permissionMode: 'bypass',
  reasoningEffort: 'high',
  activeWorkspaceId: 'workspace-a',
  activeConversationId: 'conversation-a',
}

const task: ScheduledTask = {
  id: 'task-1',
  name: '每日检查',
  prompt: '检查项目',
  workspaceId: 'workspace-b',
  model: 'task-model',
  reasoningEffort: 'low',
  permissionMode: 'plan',
  schedule: { kind: 'daily', time: '09:00' },
  enabled: true,
  nextRunAt: '2026-11-29T09:00:00+08:00',
  createdAt: '2026-11-28T09:00:00+08:00',
  updatedAt: '2026-11-28T09:00:00+08:00',
}

describe('turn execution context', () => {
  it('uses global settings for interactive turns', () => {
    expect(resolveTurnExecutionContext(settings)).toEqual({
      model: 'global-model',
      permissionMode: 'bypass',
      reasoningEffort: 'high',
    })
  })

  it('keeps scheduled model and permissions isolated from global settings', () => {
    const execution = scheduledTaskExecution(task, 'run-1')
    expect(execution).toEqual({
      model: 'task-model',
      permissionMode: 'plan',
      reasoningEffort: 'low',
      scheduledTaskId: 'task-1',
      scheduledRunId: 'run-1',
    })
    expect(settings.model).toBe('global-model')
    expect(settings.permissionMode).toBe('bypass')
  })
})
