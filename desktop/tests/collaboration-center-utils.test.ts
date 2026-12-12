import { describe, expect, it } from 'vitest'
import type { CollaborationTask } from '@shared/types'
import {
  canCancelCollaborationTask,
  canContinueCollaborationTask,
  canRetryCollaborationTask,
  collaborationStatusLabels,
  filterCollaborationTasks,
} from '../src/renderer/collaboration-center-utils'

function task(status: CollaborationTask['status']): CollaborationTask {
  return {
    id: status,
    originConversationId: 'a',
    targetConversationId: 'b',
    workspaceId: 'workspace',
    instruction: 'Work',
    status,
    depth: 1,
    createdAt: '2026-11-28T00:00:00.000Z',
    updatedAt: '2026-11-28T00:00:00.000Z',
  }
}

describe('collaboration center utilities', () => {
  it('filters active, completed and unsuccessful tasks', () => {
    const tasks = [task('queued'), task('running'), task('completed'), task('failed'), task('interrupted')]
    expect(filterCollaborationTasks(tasks, 'all')).toHaveLength(5)
    expect(filterCollaborationTasks(tasks, 'queued').map((item) => item.status)).toEqual(['queued'])
    expect(filterCollaborationTasks(tasks, 'running').map((item) => item.status)).toEqual(['running'])
    expect(filterCollaborationTasks(tasks, 'completed').map((item) => item.status)).toEqual(['completed'])
    expect(filterCollaborationTasks(tasks, 'failed').map((item) => item.status)).toEqual(['failed', 'interrupted'])
  })

  it('only exposes valid actions for each status', () => {
    expect(canCancelCollaborationTask(task('queued'))).toBe(true)
    expect(canCancelCollaborationTask(task('running'))).toBe(true)
    expect(canCancelCollaborationTask(task('completed'))).toBe(false)
    expect(canRetryCollaborationTask(task('failed'))).toBe(true)
    expect(canRetryCollaborationTask(task('interrupted'))).toBe(true)
    expect(canRetryCollaborationTask(task('running'))).toBe(false)
    expect(canContinueCollaborationTask(task('completed'))).toBe(true)
    expect(canContinueCollaborationTask(task('failed'))).toBe(false)
  })

  it('uses explicit labels instead of raw status IDs', () => {
    expect(collaborationStatusLabels.queued).toBe('排队')
    expect(collaborationStatusLabels.running).toBe('运行中')
    expect(collaborationStatusLabels.completed).toBe('已完成')
    expect(collaborationStatusLabels.failed).toBe('失败')
    expect(collaborationStatusLabels.interrupted).toBe('已停止')
  })
})
