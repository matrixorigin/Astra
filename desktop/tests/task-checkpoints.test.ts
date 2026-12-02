import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { execFile } from 'node:child_process'
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import type { ChatMessage, Conversation, TaskCheckpoint } from '@shared/types'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { captureWorkspaceTree } from '../src/main/change-set'
import {
  appendConversationCheckpoint,
  checkpointContinuationPrompt,
  checkpointHistory,
  isLatestConversationCheckpoint,
  removeTaskCheckpointData,
  retainTaskCheckpointTrees,
  saveTaskCheckpointMessage,
} from '../src/main/task-checkpoints'

const execute = promisify(execFile)
const git = (cwd: string, args: string[]) => execute('git', ['-C', cwd, ...args])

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

async function exists(filePath: string): Promise<boolean> {
  return access(filePath).then(() => true).catch(() => false)
}

describe('task checkpoints', () => {
  let root = ''
  let repo = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-task-checkpoint-'))
    state.userData = path.join(root, 'app')
    repo = path.join(root, 'repo')
    await mkdir(state.userData, { recursive: true })
    await mkdir(repo, { recursive: true })
    await execute('git', ['init', '--quiet', repo])
    await git(repo, ['config', 'user.name', 'Test'])
    await git(repo, ['config', 'user.email', 'test@example.invalid'])
    await writeFile(path.join(repo, 'tracked.txt'), 'base\n')
    await writeFile(path.join(repo, 'delete.txt'), 'delete me\n')
    await git(repo, ['add', '.'])
    await git(repo, ['commit', '--quiet', '-m', 'Initial'])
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
    await expect(checkpointHistory(target, checkpoint({ messageId: 'missing' }))).rejects.toThrow('已不存在')
  })

  it('retains Git trees under namespaced refs and removes them with the checkpoint', async () => {
    const saved = checkpoint({ workspaceTree: (await captureWorkspaceTree(repo))! })
    await retainTaskCheckpointTrees(saved)
    const ref = 'refs/astra-desktop/checkpoints/conversation/checkpoint/worktree'
    expect((await git(repo, ['show-ref', '--verify', ref])).stdout).toContain(saved.workspaceTree!.worktreeTree)
    await removeTaskCheckpointData(saved)
    await expect(git(repo, ['show-ref', '--verify', ref])).rejects.toThrow()
  })

  it('asks the model to continue without repeating completed tools', () => {
    const prompt = checkpointContinuationPrompt(checkpoint({ label: '完成写入' }))
    expect(prompt).toContain('完成写入')
    expect(prompt).toContain('不要重复执行已经完成的工具')
    expect(prompt).toContain('保留这些修改')
  })
})
