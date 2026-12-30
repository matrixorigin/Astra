import { describe, expect, it } from 'vitest'
import type { Conversation, DesktopSnapshot, Workspace } from '@shared/types'
import { applyWorkspacePolicy, isAllowedWorkspacePath, workspaceName } from '../src/main/workspace-policy'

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
  it('uses directory names without assigning a preferred order to particular projects', () => {
    const workspaces = [
      workspace('assets', 'Workspace', 'design-assets'),
      workspace('site', 'documentation-site'),
      workspace('app', 'sample-app'),
    ]
    const conversations = workspaces.map((item) => conversation(`conversation-${item.id}`, item.id))
    const result = applyWorkspacePolicy({
      workspaces,
      conversations,
      settings: {
        model: 'test',
        permissionMode: 'prompt',
        activeWorkspaceId: 'site',
        activeConversationId: 'conversation-site',
      },
    })

    expect(result.workspaces.map((item) => item.name)).toEqual(['design-assets', 'documentation-site', 'sample-app'])
    expect(result.conversations).toEqual(conversations)
    expect(result.archivedWorkspaces).toEqual([])
    expect(result.archivedConversations).toEqual([])
    expect(result.settings.activeWorkspaceId).toBe('site')
    expect(result.settings.activeConversationId).toBe('conversation-site')
  })

  it('allows project directories from any machine while rejecting the filesystem root', () => {
    expect(isAllowedWorkspacePath('/Users/test/Documents/ChatGPT/sample-app')).toBe(true)
    expect(isAllowedWorkspacePath('/Users/test/Documents/ChatGPT/sample-app-backup')).toBe(true)
    expect(isAllowedWorkspacePath('/Users/test/Documents/ChatGPT/other')).toBe(true)
    expect(isAllowedWorkspacePath('/')).toBe(false)
  })

  it('derives portable names for arbitrary project directories', () => {
    expect(workspaceName('/Volumes/Projects/my-agent-app')).toBe('my-agent-app')
    expect(isAllowedWorkspacePath('/Volumes/Projects/my-agent-app')).toBe(true)
  })

  it('preserves a valid active workspace and conversation', () => {
    const settings: DesktopSnapshot['settings'] = {
      model: 'test',
      permissionMode: 'prompt',
      activeWorkspaceId: 'app',
      activeConversationId: 'conversation-app',
    }
    const result = applyWorkspacePolicy({
      workspaces: [workspace('app', 'Sample Project')],
      conversations: [conversation('conversation-app', 'app')],
      settings,
    })

    expect(result.changed).toBe(false)
    expect(result.settings).toEqual(settings)
  })

  it('keeps dynamically discovered managed workspaces', () => {
    const managed = { ...workspace('managed', 'my-miniprogram'), managed: true }
    const snapshot = { ...workspace('snapshot', 'test1127（Codex 快照）'), managed: true, codexSourcePath: '/Projects/test1127' }
    const result = applyWorkspacePolicy({
      workspaces: [workspace('site', 'documentation-site'), managed, snapshot],
      conversations: [conversation('conversation-managed', 'managed'), conversation('conversation-snapshot', 'snapshot')],
      settings: {
        model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'snapshot', activeConversationId: 'conversation-snapshot',
      },
    })
    expect(result.workspaces.map((item) => item.name)).toEqual(['documentation-site', 'my-miniprogram', 'test1127'])
    expect(result.archivedWorkspaces).toEqual([])
    expect(result.archivedConversations).toEqual([])
    expect(result.settings.activeWorkspaceId).toBe('snapshot')
  })

  it('prefers the private Codex copy and merges a duplicate native workspace into it', () => {
    const native = workspace('app', 'Sample Project')
    const managed = {
      ...workspace('app-copy', 'Sample Project（Codex 快照）'),
      managed: true,
      codexSourcePath: native.path,
      path: '/Astra/workspaces/codex/app/repository',
    }
    const nativeConversation = conversation('native-chat', native.id)
    const codexConversation = { ...conversation('codex-chat', managed.id), source: 'codex' as const }
    const result = applyWorkspacePolicy({
      workspaces: [native, managed],
      conversations: [nativeConversation, codexConversation],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: native.id, activeConversationId: nativeConversation.id },
    })

    expect(result.workspaces).toHaveLength(1)
    expect(result.workspaces[0]).toMatchObject({ id: managed.id, name: 'Sample Project', path: managed.path, managed: true })
    expect(result.conversations.map((item) => item.workspaceId)).toEqual([managed.id, managed.id])
    expect(result.archivedWorkspaces).toEqual([])
    expect(result.archivedConversations).toEqual([])
    expect(result.workspaceIdMap.get(native.id)).toBe(managed.id)
    expect(result.settings.activeWorkspaceId).toBe(managed.id)
    expect(result.settings.activeConversationId).toBe(nativeConversation.id)
  })

  it('removes Codex workspaces whose conversations are all archived', () => {
    const managed = {
      ...workspace('tools-copy', 'tools（Codex 快照）'),
      managed: true,
      codexSourcePath: '/Projects/tools',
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
      ...workspace('app', '我的 Sample Project', 'Sample Project'),
      nameCustomized: true,
      emoji: '🚀',
      color: 'blue' as const,
      shape: 'circle' as const,
      pinned: true,
    }
    const result = applyWorkspacePolicy({
      workspaces: [workspace('site', 'documentation-site'), customized],
      conversations: [],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'app', activeConversationId: null },
    })
    expect(result.workspaces[0]).toMatchObject({ id: 'app', name: '我的 Sample Project', emoji: '🚀', color: 'blue', shape: 'circle' })
  })
})
