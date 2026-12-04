import { describe, expect, it } from 'vitest'
import type { Conversation } from '@shared/types'
import { buildConversationGroups, buildRecentConversationItems, buildWorkspaceConversationItems } from '../src/renderer/conversation-groups'

function conversation(id: string, overrides: Partial<Conversation> = {}): Conversation {
  return {
    id,
    workspaceId: 'workspace-a',
    title: id,
    model: 'test',
    messages: [],
    createdAt: '2026-11-27T00:00:00.000Z',
    updatedAt: '2026-11-27T00:00:00.000Z',
    source: 'astra',
    ...overrides,
  }
}

describe('conversation grouping', () => {
  it('shows global pins across workspaces without duplicating them', () => {
    const global = conversation('global', { workspaceId: 'workspace-b', pinnedGlobal: true })
    const local = conversation('local')
    const groups = buildConversationGroups([global, local], 'workspace-a', '', false)
    expect(groups.find((group) => group.key === 'global-pins')?.items.map((item) => item.id)).toEqual(['global'])
    expect(groups.flatMap((group) => group.items).filter((item) => item.id === 'global')).toHaveLength(1)
  })

  it('separates workspace pins, custom groups, and side tasks', () => {
    const items = [
      conversation('pinned', { pinnedWorkspace: true }),
      conversation('grouped', { groupName: '发布' }),
      conversation('side', { sideTask: true }),
      conversation('dated'),
    ]
    const groups = buildConversationGroups(items, 'workspace-a', '', false)
    expect(groups.find((group) => group.key === 'workspace-pins')?.items.map((item) => item.id)).toEqual(['pinned'])
    expect(groups.find((group) => group.key === 'group:发布')?.items.map((item) => item.id)).toEqual(['grouped'])
    expect(groups.find((group) => group.key === 'side-tasks')?.items.map((item) => item.id)).toEqual(['side'])
  })

  it('keeps archived conversations out of normal groups and scopes the archive view', () => {
    const archived = conversation('archived', { archivedAt: '2026-11-26T00:00:00.000Z' })
    const other = conversation('other', { workspaceId: 'workspace-b', archivedAt: '2026-11-26T00:00:00.000Z' })
    expect(buildConversationGroups([archived, other], 'workspace-a', '', false).flatMap((group) => group.items)).toEqual([])
    expect(buildConversationGroups([archived, other], 'workspace-a', '', true)[0].items.map((item) => item.id)).toEqual(['archived'])
  })

  it('searches global pins and current-workspace conversations together', () => {
    const global = conversation('global-match', { workspaceId: 'workspace-b', pinnedGlobal: true, title: 'Shared match' })
    const local = conversation('local-match', { title: 'Local match' })
    const hidden = conversation('hidden', { title: 'Other workspace' })
    const groups = buildConversationGroups([global, local, hidden], 'workspace-a', 'match', false)
    expect(groups[0].items.map((item) => item.id).sort()).toEqual(['global-match', 'local-match'])
  })

  it('searches message text across all workspaces', () => {
    const current = conversation('local-title', { title: 'Current title', messages: [] })
    const match = conversation('message-match', {
      title: 'Different title',
      workspaceId: 'workspace-b',
      messages: [{
        id: 'message',
        role: 'user',
        text: 'Find the deployment failure',
        createdAt: '2026-11-27T00:00:00.000Z',
        tools: [],
      }],
    })
    const hidden = conversation('hidden', { title: 'No text' })
    const groups = buildConversationGroups([current, match, hidden], 'workspace-a', 'deployment', false)
    expect(groups).toHaveLength(1)
    expect(groups[0].items.map((item) => item.id)).toEqual(['message-match'])
  })

  it('keeps global pins in their owning workspace without duplicating them', () => {
    const ownGlobal = conversation('own-global', { pinnedGlobal: true })
    const own = conversation('own')
    const otherGlobal = conversation('other-global', { workspaceId: 'workspace-b', pinnedGlobal: true })
    const archived = conversation('archived', { archivedAt: '2026-11-26T00:00:00.000Z' })

    expect(buildWorkspaceConversationItems([own, otherGlobal, ownGlobal, archived], 'workspace-a').map((item) => item.id))
      .toEqual(['own-global', 'own'])
    expect(buildWorkspaceConversationItems([own, otherGlobal, ownGlobal, archived], 'workspace-b').map((item) => item.id))
      .toEqual(['other-global'])
  })

  it('builds a cross-workspace recent list by update time without archived conversations', () => {
    const older = conversation('older', { updatedAt: '2026-11-25T00:00:00.000Z' })
    const newest = conversation('newest', { workspaceId: 'workspace-b', updatedAt: '2026-11-28T00:00:00.000Z' })
    const archived = conversation('archived', { updatedAt: '2026-11-29T00:00:00.000Z', archivedAt: '2026-11-29T01:00:00.000Z' })
    const middle = conversation('middle', { updatedAt: '2026-11-27T00:00:00.000Z' })
    const items = [older, newest, archived, middle]

    expect(buildRecentConversationItems(items).map((item) => item.id)).toEqual(['newest', 'middle', 'older'])
    expect(items.map((item) => item.id)).toEqual(['older', 'newest', 'archived', 'middle'])
  })

  it('limits the recent list to the requested number of conversations', () => {
    const items = Array.from({ length: 12 }, (_, index) => conversation(`conversation-${index}`, {
      updatedAt: new Date(Date.UTC(2026, 10, 27, 0, index)).toISOString(),
    }))

    expect(buildRecentConversationItems(items)).toHaveLength(10)
    expect(buildRecentConversationItems(items, 2).map((item) => item.id)).toEqual(['conversation-11', 'conversation-10'])
  })
})
