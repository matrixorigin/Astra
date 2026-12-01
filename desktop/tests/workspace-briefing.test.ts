import { describe, expect, it } from 'vitest'
import { execFileSync } from 'node:child_process'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import type { Conversation, ProjectKnowledge, Workspace, WorkspaceMemory } from '@shared/types'
import {
  buildWorkspaceBriefing,
  conversationReference,
  readProjectKnowledge,
  shouldSeedWorkspaceContext,
  summarizeConversation,
  workspaceContinuationPrompt,
} from '../src/main/workspace-briefing'

const workspace: Workspace = { id: 'workspace', path: '/tmp/project', name: 'Project' }

function message(id: string, role: 'user' | 'assistant' | 'system', text: string, status: 'completed' | 'failed' | 'queued' = 'completed'): Conversation['messages'][number] {
  return { id, role, text, status, createdAt: `2026-11-26T00:00:0${id.length}.000Z`, tools: [] }
}

function conversation(id: string, messages: Conversation['messages']): Conversation {
  return {
    id,
    workspaceId: workspace.id,
    title: `Task ${id}`,
    model: 'test',
    messages,
    createdAt: '2026-11-26T00:00:00.000Z',
    updatedAt: '2026-11-26T01:00:00.000Z',
    source: 'astra',
  }
}

const project: ProjectKnowledge = {
  checkedAt: '2026-11-27T00:00:00.000Z',
  isGit: true,
  branch: 'feat/test',
  changes: [{ status: 'M', path: 'src/app.ts' }],
  changeCount: 1,
  changesTruncated: false,
  diffStat: 'src/app.ts | 2 +-',
  topLevelEntries: ['src/', 'package.json'],
  entriesTruncated: false,
  testCommands: ['test: vitest run'],
}

function memory(status: 'candidate' | 'confirmed', enabled: boolean): WorkspaceMemory {
  return {
    id: `${status}-${enabled}`,
    workspaceId: workspace.id,
    kind: 'convention',
    content: status === 'candidate' ? '候选内容不能注入' : '已确认的项目约定',
    status,
    enabled,
    createdAt: '2026-11-26T00:00:00.000Z',
    updatedAt: '2026-11-26T00:00:00.000Z',
  }
}

describe('workspace briefing and references', () => {
  it('seeds only new native tasks and still seeds a retry after an unsuccessful first turn', () => {
    expect(shouldSeedWorkspaceContext(conversation('new', []))).toBe(true)
    expect(shouldSeedWorkspaceContext(conversation('retry', [message('1', 'user', '重试'), message('22', 'assistant', '', 'failed')]))).toBe(true)
    expect(shouldSeedWorkspaceContext(conversation('old', [message('22', 'assistant', '历史回答')]))).toBe(false)
    expect(shouldSeedWorkspaceContext({ ...conversation('seeded', []), workspaceContextSeeded: true })).toBe(false)
    expect(shouldSeedWorkspaceContext({ ...conversation('codex', []), source: 'codex' })).toBe(false)
    expect(shouldSeedWorkspaceContext({ ...conversation('side', []), sideTask: true })).toBe(false)
  })

  it('builds separate memory, completion, unresolved and realtime project layers', () => {
    const completed = conversation('done', [message('1', 'user', '完成目标'), message('22', 'assistant', '已经完成并验证。')])
    const failed = conversation('failed', [message('33', 'system', '上一次任务失败', 'failed')])
    const briefing = buildWorkspaceBriefing(workspace, [memory('confirmed', true), memory('confirmed', false), memory('candidate', false)], [completed, failed], project)

    expect(briefing.memories.map((item) => item.content)).toEqual(['已确认的项目约定'])
    expect(briefing.recentCompleted[0].summary).toBe('已经完成并验证。')
    expect(briefing.unresolved.map((item) => item.conversationId)).toEqual(['failed'])
    expect(briefing.project.changes[0].path).toBe('src/app.ts')
  })

  it('injects only confirmed memory and bounded reference summaries into a new task', () => {
    const old = conversation('old', [
      message('1', 'user', `OLD_SECRET_${'x'.repeat(5_000)}`),
      message('22', 'assistant', '旧任务结论：保留现有接口。'),
    ])
    const reference = conversationReference(old, workspace)
    const briefing = buildWorkspaceBriefing(workspace, [memory('confirmed', true), memory('candidate', false)], [], project)
    const prompt = workspaceContinuationPrompt(briefing, [reference], '开始新任务')

    expect(prompt).toContain('已确认的项目约定')
    expect(prompt).not.toContain('候选内容不能注入')
    expect(prompt).toContain('conversation_reference id="old"')
    expect(prompt).toContain('旧任务结论：保留现有接口。')
    expect(prompt).toContain('开始新任务')
    expect(prompt).not.toContain(old.messages[0].text)
    expect(prompt).not.toContain('x'.repeat(2_000))
    expect(summarizeConversation(old).length).toBeLessThanOrEqual(3_200)
  })

  it('reads Git status, project structure and test commands fresh from disk', async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), 'astra-project-knowledge-'))
    try {
      execFileSync('git', ['init', '-b', 'main', root])
      await writeFile(path.join(root, 'package.json'), JSON.stringify({ scripts: { test: 'vitest run', build: 'tsc' } }))
      await writeFile(path.join(root, 'notes.txt'), 'uncommitted\n')
      const knowledge = await readProjectKnowledge(root)
      expect(knowledge.isGit).toBe(true)
      expect(knowledge.branch).toBe('main')
      expect(knowledge.changes).toEqual([
        { status: '??', path: 'notes.txt' },
        { status: '??', path: 'package.json' },
      ])
      expect(knowledge.topLevelEntries).toEqual(['notes.txt', 'package.json'])
      expect(knowledge.testCommands).toEqual(['test: vitest run'])

      execFileSync('git', ['-C', root, 'config', 'user.email', 'astra-test@example.invalid'])
      execFileSync('git', ['-C', root, 'config', 'user.name', 'Astra Test'])
      execFileSync('git', ['-C', root, 'add', 'notes.txt', 'package.json'])
      execFileSync('git', ['-C', root, 'commit', '-m', 'initial'])
      await writeFile(path.join(root, 'notes.txt'), 'modified\n')
      const modified = await readProjectKnowledge(root)
      expect(modified.changes).toEqual([{ status: 'M', path: 'notes.txt' }])
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  })
})
