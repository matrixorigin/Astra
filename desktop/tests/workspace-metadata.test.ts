import { describe, expect, it } from 'vitest'
import type { Conversation, Workspace, WorkspaceColor, WorkspaceShape } from '@shared/types'
import { activeWorkspaceConversationIds, applyWorkspaceMetadata, normalizeWorkspaceEmoji, orderWorkspaces } from '../src/main/workspace-metadata'

const workspace: Workspace = { id: 'workspace', name: 'Project', path: '/Projects/project' }

function conversation(id: string, workspaceId: string, archivedAt?: string): Conversation {
  return {
    id,
    workspaceId,
    title: id,
    model: 'test',
    messages: [],
    createdAt: '2026-11-27T00:00:00.000Z',
    updatedAt: '2026-11-27T00:00:00.000Z',
    archivedAt,
  }
}

describe('workspace metadata', () => {
  it('persists a custom name and appearance without changing the directory', () => {
    const updated = applyWorkspaceMetadata(workspace, {
      name: '  产品   工作台  ',
      emoji: '🚀',
      color: 'blue',
      shape: 'diamond',
      pinned: true,
    })
    expect(updated).toMatchObject({
      name: '产品 工作台',
      nameCustomized: true,
      emoji: '🚀',
      color: 'blue',
      shape: 'diamond',
      pinned: true,
      path: workspace.path,
    })
  })

  it('accepts compound emoji and clears appearance emoji', () => {
    expect(normalizeWorkspaceEmoji('👨‍👩‍👧‍👦')).toBe('👨‍👩‍👧‍👦')
    expect(normalizeWorkspaceEmoji('  🚀  ')).toBe('🚀')
    expect(applyWorkspaceMetadata({ ...workspace, emoji: '🚀' }, { emoji: null }).emoji).toBeUndefined()
    expect(() => normalizeWorkspaceEmoji('🚀🎮')).toThrow('请输入一个表情')
    expect(() => normalizeWorkspaceEmoji('A')).toThrow('请输入一个表情')
  })

  it('rejects invalid names and runtime appearance values', () => {
    expect(() => applyWorkspaceMetadata(workspace, { name: '../outside' })).toThrow('工作区名称只能包含')
    expect(() => applyWorkspaceMetadata(workspace, { color: 'unknown' as WorkspaceColor })).toThrow('工作区颜色无效')
    expect(() => applyWorkspaceMetadata(workspace, { shape: 'unknown' as WorkspaceShape })).toThrow('工作区形状无效')
  })

  it('keeps pinned workspaces first with stable relative order', () => {
    const items = [
      { ...workspace, id: 'a' },
      { ...workspace, id: 'b', pinned: true },
      { ...workspace, id: 'c' },
      { ...workspace, id: 'd', pinned: true },
    ]
    expect(orderWorkspaces(items).map((item) => item.id)).toEqual(['b', 'd', 'a', 'c'])
    expect(items.map((item) => item.id)).toEqual(['a', 'b', 'c', 'd'])
  })

  it('selects only unarchived conversations in the requested workspace', () => {
    const conversations = [
      conversation('active', 'workspace'),
      conversation('archived', 'workspace', '2026-11-27T01:00:00.000Z'),
      conversation('other', 'other'),
    ]
    expect(activeWorkspaceConversationIds(conversations, 'workspace')).toEqual(['active'])
  })
})
