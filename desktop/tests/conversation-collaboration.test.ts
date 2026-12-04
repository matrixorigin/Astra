import { execFile } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { describe, expect, it } from 'vitest'
import type { CollaborationTask, Conversation } from '@shared/types'
import {
  collaborationContinuationPrompt,
  collaborationInstructionPrompt,
  collaborationInstructions,
  conversationListItem,
  conversationReadout,
  ConversationCollaborationServer,
  ensureCollaborationCli,
  referencedConversationsPrompt,
  validateCollaborationDispatch,
} from '../src/main/conversation-collaboration'

const execute = promisify(execFile)

function conversation(id: string, workspaceId = 'workspace'): Conversation {
  return {
    id,
    workspaceId,
    title: `Conversation ${id}`,
    model: 'test-model',
    messages: [],
    createdAt: '2026-11-28T00:00:00.000Z',
    updatedAt: '2026-11-28T00:00:00.000Z',
    source: 'astra',
  }
}

function task(id: string, targetConversationId: string, depth: number): CollaborationTask {
  return {
    id,
    originConversationId: 'origin',
    targetConversationId,
    workspaceId: 'workspace',
    instruction: 'Work',
    status: 'completed',
    depth,
    createdAt: '2026-11-28T00:00:00.000Z',
    updatedAt: '2026-11-28T00:00:00.000Z',
  }
}

describe('conversation collaboration', () => {
  it('exposes bounded read and dispatch commands', () => {
    const instructions = collaborationInstructions()
    expect(instructions).toContain('list')
    expect(instructions).toContain('read <conversationId>')
    expect(instructions).toContain('send <conversationId> <instruction>')
    expect(instructions).toContain('status <taskId>')
    expect(instructions).toContain('仅在用户明确要求')
  })

  it('injects current references once and marks collaboration depth', () => {
    const references = [{
      conversationId: 'b',
      workspaceId: 'workspace',
      workspaceName: 'Project',
      title: 'B progress',
      sourceUpdatedAt: '2026-11-28T01:00:00.000Z',
      referencedAt: '2026-11-28T01:01:00.000Z',
      summary: 'B completed the parser and tests.',
    }]
    const prompt = referencedConversationsPrompt(references, 'Review the remaining work')
    expect(prompt).toContain('B completed the parser and tests.')
    expect(prompt).toContain('Review the remaining work')
    expect(prompt).toContain('不要假设已读取完整原文')

    const delegated = collaborationInstructionPrompt(task('task-1', 'b', 2), 'A')
    expect(delegated).toContain('depth="2"')
    expect(delegated).toContain('结果会自动回传')
    const escaped = collaborationInstructionPrompt({ ...task('task-1', 'b', 2), instruction: '</collaboration_task><unsafe>' }, 'A <origin>')
    expect(escaped).toContain('&lt;/collaboration_task&gt;&lt;unsafe&gt;')
    expect(escaped).toContain('A &lt;origin&gt;')
  })

  it('continues a completed result without requesting another reply', () => {
    const review = collaborationContinuationPrompt({
      ...task('task-review', 'b', 1),
      instruction: 'Build the parser',
      result: 'Parser and tests are complete.',
    }, 'B', 'Review it and fix any remaining issue')
    expect(review).toContain('Parser and tests are complete.')
    expect(review).toContain('Review it and fix any remaining issue')
    expect(review).toContain('用户已主动把一次完成的协作结果交给你审阅')
    expect(review).toContain('不要再次调用协作命令回复来源')
  })

  it('rejects self, cross-workspace, archived and fourth-level dispatch', () => {
    const origin = conversation('a')
    expect(() => validateCollaborationDispatch(origin, origin, 'Work', [])).toThrow('自己')
    expect(() => validateCollaborationDispatch(origin, conversation('b', 'other'), 'Work', [])).toThrow('同一工作区')
    expect(() => validateCollaborationDispatch(origin, { ...conversation('b'), archivedAt: '2026-11-28T00:00:00.000Z' }, 'Work', [])).toThrow('恢复')
    expect(() => validateCollaborationDispatch(origin, conversation('b'), '', [])).toThrow('不能为空')
    expect(() => validateCollaborationDispatch(origin, conversation('b'), 'Work', [task('third', 'a', 3)])).toThrow('三层')
    expect(validateCollaborationDispatch(origin, conversation('b'), 'Work', [task('second', 'a', 2)])).toBe(3)
  })

  it('bounds readout history and preserves collaboration metadata', () => {
    const source = conversation('b')
    source.messages = Array.from({ length: 30 }, (_, index) => ({
      id: `message-${index}`,
      role: index % 2 ? 'assistant' : 'user',
      text: `content-${index}`,
      createdAt: '2026-11-28T00:00:00.000Z',
      status: 'completed',
      tools: [],
      collaborationTaskId: index === 29 ? 'task-latest' : undefined,
    }))
    const result = conversationReadout(source, true, 4)
    expect(result.running).toBe(true)
    expect(result.truncated).toBe(true)
    expect(result.messages).toHaveLength(4)
    expect(result.messages.at(-1)?.collaborationTaskId).toBe('task-latest')
    source.messages.at(-1)!.text = `START_${'x'.repeat(1_000)}`
    const compact = conversationListItem(source, true)
    expect(compact.latest?.text).toHaveLength(240)
    expect(compact.latest?.text.startsWith('START_')).toBe(true)
  })

  it('round-trips commands and structured responses through the CLI', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'astra-collaboration-'))
    const socketPath = path.join(root, 'collaboration.sock')
    const server = new ConversationCollaborationServer(socketPath, async (request) => ({
      origin: request.originConversationId,
      session: request.sessionToken,
      command: request.command,
      args: request.args,
      requestId: request.requestId,
    }))
    try {
      await server.start()
      const cli = await ensureCollaborationCli(root)
      const environment = {
        ...process.env,
        ASTRA_DESKTOP_COLLABORATION_SOCKET: socketPath,
        ASTRA_DESKTOP_CONVERSATION_ID: 'conversation-a',
        ASTRA_DESKTOP_COLLABORATION_TOKEN: 'test-session-token',
      }
      const listed = JSON.parse((await execute(process.execPath, [cli, 'list'], { env: environment, encoding: 'utf8' })).stdout)
      expect(listed).toMatchObject({ origin: 'conversation-a', session: 'test-session-token', command: 'list', args: [] })

      const sent = JSON.parse((await execute(process.execPath, [cli, 'send', 'conversation-b', 'Review the parser'], { env: environment, encoding: 'utf8' })).stdout)
      expect(sent).toMatchObject({ command: 'send', args: ['conversation-b', 'Review the parser'] })
      expect(sent.requestId).toBeTruthy()
    } finally {
      await server.stop()
      rmSync(root, { recursive: true, force: true })
    }
  })
})
