import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mkdtemp, rm } from 'node:fs/promises'
import os from 'node:os'
import { DatabaseSync } from 'node:sqlite'
import path from 'node:path'
import type { Conversation, Workspace } from '@shared/types'
import { chunkMessageText, extractMemoryCandidates, WorkspaceMemoryStore } from '../src/main/workspace-memory'

const workspaces: Workspace[] = [
  { id: 'workspace-a', path: '/tmp/a', name: 'Alpha' },
  { id: 'workspace-b', path: '/tmp/b', name: 'Beta' },
]

function message(id: string, text: string, role: 'user' | 'assistant' = 'user'): Conversation['messages'][number] {
  return { id, role, text, createdAt: '2026-11-26T00:00:00.000Z', status: 'completed', tools: [] }
}

function conversation(id: string, workspaceId: string, text: string): Conversation {
  return {
    id,
    workspaceId,
    title: `会话 ${id}`,
    model: 'test',
    messages: [message(`${id}-message`, text)],
    createdAt: '2026-11-26T00:00:00.000Z',
    updatedAt: '2026-11-26T00:00:00.000Z',
    source: 'astra',
  }
}

describe('WorkspaceMemoryStore', () => {
  let root = ''
  let store: WorkspaceMemoryStore

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-workspace-memory-'))
    store = new WorkspaceMemoryStore(path.join(root, 'context.sqlite'))
  })

  afterEach(async () => {
    store.close()
    await rm(root, { recursive: true, force: true })
  })

  it('keeps candidates out of context until confirmed and supports the full CRUD lifecycle', () => {
    const manual = store.createMemory('workspace-a', 'preference', '优先沿用用户选择的模型。')
    const source = conversation('candidate-source', 'workspace-a', '请记住：本项目验证方式使用 pnpm test。')
    expect(store.offerCandidates(source)).toBe(1)
    expect(store.offerCandidates(source)).toBe(0)

    let enabled = store.listMemories('workspace-a', true)
    expect(enabled.map((memory) => memory.id)).toEqual([manual.id])
    const candidate = store.listMemories('workspace-a').find((memory) => memory.status === 'candidate')!
    expect(candidate.enabled).toBe(false)
    expect(() => store.updateMemory(candidate.id, { enabled: true })).toThrow('先确认')

    store.confirmMemory(candidate.id)
    enabled = store.listMemories('workspace-a', true)
    expect(enabled.map((memory) => memory.id).sort()).toEqual([manual.id, candidate.id].sort())

    store.updateMemory(candidate.id, { content: '请记住：本项目验证方式使用 pnpm typecheck && pnpm test。', enabled: false })
    expect(store.listMemories('workspace-a', true).map((memory) => memory.id)).toEqual([manual.id])
    expect(store.getMemory(candidate.id).content).toContain('typecheck')

    store.deleteMemory(manual.id)
    expect(store.listMemories('workspace-a')).toHaveLength(1)
    expect(store.clearMemories('workspace-a')).toBe(1)
    expect(store.listMemories('workspace-a')).toEqual([])
  })

  it('searches chunked Chinese and English messages with current-workspace scoping by default', () => {
    const longText = `${'前置内容。'.repeat(400)}工作区记忆接续需要保留来源。${'后续内容。'.repeat(400)}`
    expect(chunkMessageText(longText).length).toBeGreaterThan(1)
    const alpha = conversation('a', 'workspace-a', longText)
    alpha.title = '工作区记忆'
    store.syncConversations([
      alpha,
      conversation('b', 'workspace-b', '另一个工作区也讨论工作区记忆接续。'),
      conversation('english', 'workspace-a', 'The continuation prompt stays bounded.'),
    ], workspaces)

    const current = store.searchConversations('工作区记忆', 'workspace-a')
    expect(current.map((result) => result.conversationId)).toEqual(['a'])
    expect(current[0].snippet).toContain('工作区记忆接续需要保留来源')
    expect(current[0].snippet.length).toBeLessThanOrEqual(360)
    expect(store.searchConversations('工作区记忆', null).map((result) => result.conversationId).sort()).toEqual(['a', 'b'])
    expect(store.searchConversations('continu', 'workspace-a').map((result) => result.conversationId)).toEqual(['english'])
  })

  it('refreshes changed chunks and removes deleted conversations from the index', () => {
    const original = conversation('changing', 'workspace-a', '旧关键词 alpha-only')
    store.syncConversations([original], workspaces)
    expect(store.searchConversations('alpha', 'workspace-a')).toHaveLength(1)

    const changed = { ...original, messages: [message('new-message', '新关键词 beta-only')], updatedAt: '2026-11-27T00:00:00.000Z' }
    store.syncConversations([changed], workspaces)
    expect(store.searchConversations('alpha', 'workspace-a')).toEqual([])
    expect(store.searchConversations('beta', 'workspace-a')).toHaveLength(1)

    store.syncConversations([], workspaces)
    expect(store.searchConversations('', null)).toEqual([])
  })

  it.each([1, 1_000])('searches a warm projection with one SQL statement for %s conversations', (count) => {
    store.syncConversations(Array.from({ length: count }, (_, index) => (
      conversation(`indexed-${index}`, 'workspace-a', index === 0 ? 'unique phrase' : 'unrelated phrase')
    )), workspaces)
    const prepare = vi.spyOn(DatabaseSync.prototype, 'prepare')
    try {
      expect(store.searchConversations('unique', 'workspace-a').map((row) => row.conversationId)).toEqual(['indexed-0'])
      expect(store.searchConversations('unique', 'workspace-a').map((row) => row.conversationId)).toEqual(['indexed-0'])
      expect(prepare).toHaveBeenCalledTimes(2)
    } finally {
      prepare.mockRestore()
    }
  })

  it('updates a single conversation and workspace label and removes its searchable content', () => {
    const original = conversation('example', 'workspace-a', 'alpha')
    store.indexConversation(original, workspaces[0])
    const archived = { ...original, title: 'renamed', archivedAt: original.createdAt, messages: [message('new', 'beta')] }
    store.indexConversation(archived, workspaces[0])
    expect(store.searchConversations('alpha', 'workspace-a')).toEqual([])
    expect(store.searchConversations('beta', 'workspace-a')[0]).toMatchObject({ title: 'renamed', archived: true })
    store.renameWorkspace('workspace-a', 'New name')
    expect(store.searchConversations('renamed', 'workspace-a')[0]?.workspaceName).toBe('New name')
    store.deleteConversation(original.id)
    expect(store.searchConversations('beta', 'workspace-a')).toEqual([])
  })

  it('removes stale Codex indexes and imported-workspace data without touching native workspaces', () => {
    const importedWorkspaces = [...workspaces, { id: 'legacy-import', path: '/tmp/legacy', name: 'Legacy import' }]
    store.syncConversations([
      conversation('codex:stale', 'legacy-import', 'stale-imported-content'),
      conversation('astra:merged', 'workspace-b', 'merged-imported-content'),
      conversation('astra:native', 'workspace-a', 'native-content'),
    ], importedWorkspaces)
    store.createMemory('legacy-import', 'decision', 'Codex imported memory', { conversationId: 'codex:stale' })
    store.createMemory('workspace-b', 'decision', 'Merged workspace memory', { conversationId: 'astra:merged' })
    store.createMemory('workspace-a', 'decision', 'Native workspace memory', { conversationId: 'astra:native' })

    store.deleteCodexImportData(new Set(['workspace-b']))

    expect(store.searchConversations('', null).map((result) => result.conversationId)).toEqual(['astra:native'])
    expect(store.listMemories('legacy-import')).toEqual([])
    expect(store.listMemories('workspace-b')).toEqual([])
    expect(store.listMemories('workspace-a').map((memory) => memory.content)).toEqual(['Native workspace memory'])
  })

  it('only extracts explicit durable candidates, not ordinary task instructions', () => {
    expect(extractMemoryCandidates(message('ordinary', '请修复这个测试并运行一次。'))).toEqual([])
    expect(extractMemoryCandidates(message('preference', '以后默认使用 pnpm 运行项目验证。'))).toEqual([
      { kind: 'verification', content: '以后默认使用 pnpm 运行项目验证。' },
    ])
  })
})
