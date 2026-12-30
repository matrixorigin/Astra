import { describe, expect, it } from 'vitest'
import type { CollaborationTask, Conversation } from '@shared/types'
import {
  COLLABORATION_QUEUE_INCOMPLETE_REASON,
  COLLABORATION_RESTART_INTERRUPT_REASON,
  interruptRecoveredConversationRuntime,
  planCollaborationRecovery,
} from '../src/main/collaboration-recovery'

function conversation(id: string): Conversation {
  return {
    id,
    workspaceId: 'workspace',
    title: id,
    model: 'test-model',
    messages: [],
    createdAt: '2026-11-29T00:00:00.000Z',
    updatedAt: '2026-11-29T00:00:00.000Z',
    source: 'astra',
  }
}

function task(id: string, status: CollaborationTask['status'], target = 'target'): CollaborationTask {
  return {
    id,
    originConversationId: 'origin',
    targetConversationId: target,
    workspaceId: 'workspace',
    instruction: 'Work',
    status,
    depth: 1,
    createdAt: '2026-11-29T00:00:00.000Z',
    updatedAt: '2026-11-29T00:00:00.000Z',
  }
}

describe('collaboration restart recovery', () => {
  it('settles stale streaming state loaded from external conversation snapshots', () => {
    const target = conversation('target')
    target.messages = [{
      id: 'assistant',
      role: 'assistant',
      text: 'Partial',
      createdAt: '2026-11-29T00:00:00.000Z',
      status: 'streaming',
      tools: [{ id: 'tool', name: 'shell', status: 'running', description: 'Work' }],
    }]
    target.checkpoints = [{
      id: 'checkpoint', conversationId: target.id, messageId: 'assistant', kind: 'turn_started', label: 'Start',
      status: 'running', createdAt: '2026-11-29T00:00:00.000Z', updatedAt: '2026-11-29T00:00:00.000Z', messageCount: 1,
    }]
    expect(interruptRecoveredConversationRuntime(target, '2026-11-29T02:00:00.000Z')).toBe(true)
    expect(target.messages[0]?.status).toBe('interrupted')
    expect(target.messages[0]?.tools[0]?.status).toBe('failed')
    expect(target.checkpoints[0]).toMatchObject({ status: 'interrupted', updatedAt: '2026-11-29T02:00:00.000Z' })
    expect(interruptRecoveredConversationRuntime(target)).toBe(false)
  })

  it('resumes only persisted queue entries and deduplicates their targets', () => {
    const target = conversation('target')
    target.messages = ['one', 'two'].map((id) => ({
      id,
      role: 'user',
      text: id,
      createdAt: '2026-11-29T00:00:00.000Z',
      status: 'queued',
      tools: [],
      collaborationTaskId: id,
    }))
    const plan = planCollaborationRecovery([target], [
      task('one', 'queued'),
      task('two', 'queued'),
      task('done', 'completed'),
    ])
    expect(plan.resumeConversationIds).toEqual(['target'])
    expect(plan.interruptTasks).toEqual([])
  })

  it('interrupts running work instead of replaying possible side effects', () => {
    const plan = planCollaborationRecovery([conversation('target')], [task('running', 'running')])
    expect(plan.resumeConversationIds).toEqual([])
    expect(plan.interruptTasks).toEqual([{ taskId: 'running', reason: COLLABORATION_RESTART_INTERRUPT_REASON }])
  })

  it('marks incomplete queue metadata stopped rather than inventing a retry', () => {
    const target = conversation('target')
    target.messages = [{
      id: 'started',
      role: 'user',
      text: 'Work',
      createdAt: '2026-11-29T00:00:00.000Z',
      status: 'completed',
      tools: [],
      collaborationTaskId: 'incomplete',
    }]
    const plan = planCollaborationRecovery([target], [task('incomplete', 'queued')])
    expect(plan.interruptTasks).toEqual([{ taskId: 'incomplete', reason: COLLABORATION_QUEUE_INCOMPLETE_REASON }])
  })

  it('does not resume archived, unavailable, or missing targets', () => {
    const archived = { ...conversation('archived'), archivedAt: '2026-11-29T01:00:00.000Z' }
    const unavailable = { ...conversation('unavailable'), resumeUnavailable: true }
    const plan = planCollaborationRecovery([archived, unavailable], [
      task('archived-task', 'queued', 'archived'),
      task('unavailable-task', 'queued', 'unavailable'),
      task('missing-task', 'queued', 'missing'),
    ])
    expect(plan.resumeConversationIds).toEqual([])
    expect(plan.interruptTasks.map((item) => item.taskId)).toEqual(['archived-task', 'unavailable-task', 'missing-task'])
  })
})
