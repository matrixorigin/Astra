import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import type { ChatMessage, Conversation, TaskCheckpoint } from '@shared/types'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import {
  appendConversationCheckpoint,
  checkpointContinuationPrompt,
  checkpointHistory,
  isLatestConversationCheckpoint,
  removeTaskCheckpointData,
  saveTaskCheckpointMessage,
} from '../src/main/task-checkpoints'

function message(id: string, role: ChatMessage['role'], text: string): ChatMessage {
  return { id, role, text, createdAt: '2026-11-28T00:00:00.000Z', status: 'completed', tools: [] }
}

function conversation(messages: ChatMessage[]): Conversation {
  return {
    id: 'conversation',
    workspaceId: 'workspace',
    title: 'Checkpoint QA',
    model: 'test-model',
    messages,
    createdAt: '2026-11-28T00:00:00.000Z',
    updatedAt: '2026-11-28T00:00:00.000Z',
    source: 'astra',
  }
}

function checkpoint(overrides: Partial<TaskCheckpoint> = {}): TaskCheckpoint {
  return {
    id: 'checkpoint',
    conversationId: 'conversation',
    messageId: 'assistant',
    kind: 'turn_completed',
    label: '完成文件修改',
    status: 'completed',
    createdAt: '2026-11-28T00:00:00.000Z',
    updatedAt: '2026-11-28T00:00:00.000Z',
    messageCount: 2,
    ...overrides,
  }
}

describe('task checkpoints', () => {
  let root = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-task-checkpoint-'))
    state.userData = path.join(root, 'app')
  })

  afterEach(async () => {
    await rm(root, { recursive: true, force: true })
  })

  it('keeps the newest checkpoints and links them to their message', () => {
    const target = conversation([message('user', 'user', 'Start'), message('assistant', 'assistant', 'Done')])
    for (let index = 0; index < 85; index += 1) {
      appendConversationCheckpoint(target, checkpoint({ id: `checkpoint-${index}` }))
    }
    expect(target.checkpoints).toHaveLength(80)
    expect(target.checkpoints?.[0].id).toBe('checkpoint-84')
    expect(target.messages[1].checkpointIds?.[0]).toBe('checkpoint-84')
    expect(target.messages[1].checkpointIds).toHaveLength(80)
    expect(isLatestConversationCheckpoint(target, 'checkpoint-84')).toBe(true)
  })

  it('branches from an immutable copy through the checkpoint message', async () => {
    const target = conversation([
      message('user', 'user', 'Start'),
      message('assistant', 'assistant', 'Done'),
      message('later', 'user', 'Later change'),
    ])
    const early = message('assistant', 'assistant', 'Early result')
    const snapshotPath = await saveTaskCheckpointMessage('frozen-message', early)
    target.messages[1].text = 'Later result'
    const history = await checkpointHistory(target, checkpoint({ messageSnapshotPath: snapshotPath }))
    expect(history.map((item) => item.id)).toEqual(['user', 'assistant'])
    expect(history[1].text).toBe('Early result')
    history[1].text = 'Changed copy'
    expect(target.messages[1].text).toBe('Later result')
    await expect(checkpointHistory(target, checkpoint({ messageId: 'missing' }))).rejects.toThrow('无法与恢复后的消息确认对应关系')
  })

  it('removes only the frozen message file for an evicted checkpoint', async () => {
    const snapshot = message('assistant', 'assistant', 'Done')
    const removed = await saveTaskCheckpointMessage('removed', snapshot)
    const retained = await saveTaskCheckpointMessage('retained', snapshot)
    const legacyCheckpoint = {
      ...checkpoint({ messageSnapshotPath: removed }),
      workspaceTree: { repoRoot: 'old-workspace', workspaceRelative: '.', worktreeTree: 'old-tree' },
    }
    await removeTaskCheckpointData(legacyCheckpoint)
    await expect(readFile(removed)).rejects.toMatchObject({ code: 'ENOENT' })
    expect(JSON.parse(await readFile(retained, 'utf8'))).toEqual(snapshot)
  })

  it('asks the model to continue without repeating completed tools', () => {
    const prompt = checkpointContinuationPrompt(checkpoint({ label: '完成写入' }))
    expect(prompt).toContain('完成写入')
    expect(prompt).toContain('不要重复执行已经完成的工具')
    expect(prompt).toContain('保留这些修改')
  })
})
