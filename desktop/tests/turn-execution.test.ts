import { describe, expect, it, vi } from 'vitest'
import { bindConversationThread, resolveTurnExecutionContext, respondToApproval, scheduledTaskExecution } from '../src/main/turn-execution'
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

describe('approval response ordering', () => {
  it('keeps scheduled cleanup pending when the CLI rejects the response', async () => {
    const process = { request: vi.fn().mockRejectedValue(new Error('response failed')) }
    const afterAccepted = vi.fn()
    await expect(respondToApproval(process, 'approval-1', 'allow_once', afterAccepted)).rejects.toThrow('response failed')
    expect(afterAccepted).not.toHaveBeenCalled()
  })

  it('clears scheduled approval state only after CLI acceptance', async () => {
    const process = { request: vi.fn().mockResolvedValue({}) }
    const afterAccepted = vi.fn().mockResolvedValue(undefined)
    await respondToApproval(process, 'approval-1', 'allow_once', afterAccepted)
    expect(afterAccepted).toHaveBeenCalledOnce()
  })
})

describe('bindConversationThread', () => {
  it('uses the acknowledged CLI session for an imported conversation', async () => {
    const request = vi.fn()
    const startThread = vi.fn(async () => 'cli-session')
    await expect(bindConversationThread({ request }, { id: 'import', source: 'codex' }, startThread, false))
      .resolves.toEqual({ threadId: 'cli-session', created: true, restartedRuntime: false })
    expect(request).not.toHaveBeenCalled()
  })

  it('binds to the existing server session after the CLI acknowledges resume', async () => {
    const request = vi.fn(async () => ({}))
    const startThread = vi.fn()
    await expect(bindConversationThread({ request }, { id: 'desktop-id', runtimeId: 'existing' }, startThread, false))
      .resolves.toEqual({ threadId: 'existing', created: false, restartedRuntime: false })
    expect(request).toHaveBeenCalledWith('thread/resume', { threadId: 'existing' })
    expect(startThread).not.toHaveBeenCalled()
  })

  it('creates a replacement session only after a definitive missing-session response', async () => {
    const request = vi.fn().mockRejectedValueOnce(new Error('selected Server session has no restorable canonical state'))
      .mockRejectedValueOnce(new Error('resume authentication failed'))
    const startThread = vi.fn(async () => 'replacement')
    await expect(bindConversationThread({ request }, { id: 'missing' }, startThread, false))
      .resolves.toEqual({ threadId: 'replacement', created: true, restartedRuntime: true })
    await expect(bindConversationThread({ request }, { id: 'existing' }, startThread, false))
      .rejects.toThrow('resume authentication failed')
    expect(startThread).toHaveBeenCalledTimes(1)
  })
})
