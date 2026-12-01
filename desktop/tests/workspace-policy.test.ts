import { describe, expect, it } from 'vitest'
import type { Conversation, DesktopSnapshot, Workspace } from '@shared/types'
import { applyWorkspacePolicy, DESKTOP_WORKSPACES, isAllowedWorkspacePath, workspaceDefinition } from '../src/main/workspace-policy'

function workspace(id: string, name: string, directory = name): Workspace {
  return { id, name, path: `/Projects/${directory}`, available: true }
}

function conversation(id: string, workspaceId: string): Conversation {
  return {
    id,
    workspaceId,
    title: id,
    model: 'test',
    messages: [],
    createdAt: '2026-11-26T00:00:00.000Z',
    updatedAt: '2026-11-26T00:00:00.000Z',
  }
}

describe('workspace policy', () => {
  it('keeps machine-specific workspaces with preferred names first and arbitrary projects last', () => {
    const workspaces = [
      workspace('unused', 'unused'),
      workspace('ata', 'A to A'),
      workspace('mywork', 'mywork', 'mywork'),
      workspace('sci', 'sci'),
      workspace('matrix', 'matirxflow'),
      workspace('cocos', 'cocos dashboard'),
      workspace('auto', 'autotest'),
      workspace('bot', 'OpenMausBot test'),
    ]
    const conversations = workspaces.map((item) => conversation(`conversation-${item.id}`, item.id))
    const result = applyWorkspacePolicy({
      workspaces,
      conversations,
      settings: {
        model: 'test',
        permissionMode: 'prompt',
        activeWorkspaceId: 'unused',
        activeConversationId: 'conversation-unused',
      },
    })

    expect(result.workspaces.map((item) => item.name)).toEqual([...DESKTOP_WORKSPACES.map((item) => item.name), 'unused'])
    expect(result.workspaces.find((item) => item.id === 'mywork')?.name).toBe('myyyywork')
    expect(result.conversations).toHaveLength(8)
    expect(result.archivedWorkspaces).toEqual([])
    expect(result.archivedConversations).toEqual([])
    expect(result.settings.activeWorkspaceId).toBe('unused')
    expect(result.settings.activeConversationId).toBe('conversation-unused')
  })

  it('allows project directories from any machine while rejecting the filesystem root', () => {
    expect(isAllowedWorkspacePath('/Users/test/Documents/ChatGPT/mywork')).toBe(true)
    expect(isAllowedWorkspacePath('/Users/test/Documents/ChatGPT/myyywork-backup')).toBe(true)
    expect(isAllowedWorkspacePath('/Users/test/Documents/ChatGPT/other')).toBe(true)
    expect(isAllowedWorkspacePath('/')).toBe(false)
  })

  it('derives portable names for arbitrary project directories', () => {
    expect(workspaceDefinition('/Volumes/Projects/my-agent-app')).toEqual({ name: 'my-agent-app', directory: 'my-agent-app' })
    expect(isAllowedWorkspacePath('/Volumes/Projects/my-agent-app')).toBe(true)
  })

  it('preserves a valid active workspace and conversation', () => {
    const settings: DesktopSnapshot['settings'] = {
      model: 'test',
      permissionMode: 'prompt',
      activeWorkspaceId: 'ata',
      activeConversationId: 'conversation-ata',
    }
    const result = applyWorkspacePolicy({
      workspaces: [workspace('ata', 'A to A')],
      conversations: [conversation('conversation-ata', 'ata')],
      settings,
    })

    expect(result.changed).toBe(false)
    expect(result.settings).toEqual(settings)
  })

  it('keeps dynamically discovered managed workspaces instead of applying a machine-specific allowlist', () => {
    const managed = { ...workspace('managed', 'my-miniprogram'), managed: true }
    const snapshot = { ...workspace('snapshot', 'test1127（Codex 快照）'), managed: true, codexSourcePath: '/Projects/test1127' }
    const result = applyWorkspacePolicy({
      workspaces: [workspace('matrix', 'matirxflow'), managed, snapshot],
      conversations: [conversation('conversation-managed', 'managed'), conversation('conversation-snapshot', 'snapshot')],
      settings: {
        model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'snapshot', activeConversationId: 'conversation-snapshot',
      },
    })
    expect(result.workspaces.map((item) => item.name)).toEqual(['matirxflow', 'my-miniprogram', 'test1127'])
    expect(result.archivedWorkspaces).toEqual([])
    expect(result.archivedConversations).toEqual([])
    expect(result.settings.activeWorkspaceId).toBe('snapshot')
  })

  it('prefers the private Codex copy and merges a duplicate native workspace into it', () => {
    const native = workspace('ata', 'A to A')
    const managed = {
      ...workspace('ata-copy', 'A to A（Codex 快照）'),
      managed: true,
      codexSourcePath: native.path,
      path: '/Astra/workspaces/codex/ata/repository',
    }
    const nativeConversation = conversation('native-chat', native.id)
    const codexConversation = { ...conversation('codex-chat', managed.id), source: 'codex' as const }
    const result = applyWorkspacePolicy({
      workspaces: [native, managed],
      conversations: [nativeConversation, codexConversation],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: native.id, activeConversationId: nativeConversation.id },
    })

    expect(result.workspaces).toHaveLength(1)
    expect(result.workspaces[0]).toMatchObject({ id: managed.id, name: 'A to A', path: managed.path, managed: true })
    expect(result.conversations.map((item) => item.workspaceId)).toEqual([managed.id, managed.id])
    expect(result.archivedWorkspaces).toEqual([])
    expect(result.archivedConversations).toEqual([])
    expect(result.workspaceIdMap.get(native.id)).toBe(managed.id)
    expect(result.settings.activeWorkspaceId).toBe(managed.id)
    expect(result.settings.activeConversationId).toBe(nativeConversation.id)
  })

  it('removes Codex workspaces whose conversations are all archived', () => {
    const managed = {
      ...workspace('sci-copy', 'sci（Codex 快照）'),
      managed: true,
      codexSourcePath: '/Projects/sci',
    }
    const archived = { ...conversation('archived-chat', managed.id), archivedAt: '2026-11-30T00:00:00.000Z' }
    const result = applyWorkspacePolicy({
      workspaces: [managed],
      conversations: [archived],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: managed.id, activeConversationId: archived.id },
    })

    expect(result.workspaces).toEqual([])
    expect(result.archivedWorkspaces.map((item) => item.id)).toEqual([managed.id])
    expect(result.archivedConversations.map((item) => item.id)).toEqual([archived.id])
  })

  it('preserves custom names and appearance while keeping pinned workspaces first', () => {
    const customized = {
      ...workspace('ata', '我的 A to A', 'A to A'),
      nameCustomized: true,
      emoji: '🚀',
      color: 'blue' as const,
      shape: 'circle' as const,
      pinned: true,
    }
    const result = applyWorkspacePolicy({
      workspaces: [workspace('matrix', 'matirxflow'), customized],
      conversations: [],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'ata', activeConversationId: null },
    })
    expect(result.workspaces[0]).toMatchObject({ id: 'ata', name: '我的 A to A', emoji: '🚀', color: 'blue', shape: 'circle' })
  })
})
