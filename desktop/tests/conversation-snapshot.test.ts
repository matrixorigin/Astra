import { describe, expect, it } from 'vitest'
import type { Conversation } from '@shared/types'
import { snapshotConversations } from '../src/main/conversation-snapshot'

function conversation(id: string, messages: Conversation['messages']): Conversation {
  return {
    id,
    workspaceId: 'workspace',
    title: id,
    model: 'test',
    messages,
    createdAt: '2026-01-01T00:00:00.000Z',
    updatedAt: '2026-01-01T00:00:00.000Z',
  }
}

describe('conversation snapshot summaries', () => {
  it('keeps full messages only for the active conversation and active parent subagents', () => {
    const message = { id: 'm1', role: 'user' as const, text: 'A long history message', createdAt: '2026-01-01T00:00:00.000Z', tools: [] }
    const active = conversation('active', [message])
    const inactive = conversation('inactive', [message, { ...message, id: 'm2' }])
    const subagent = { ...conversation('subagent', [message]), parentId: 'active' }
    const otherSubagent = { ...conversation('other-subagent', [message]), parentId: 'inactive' }

    const summaries = snapshotConversations([active, inactive], 'active')
    expect(summaries[0].messages).toHaveLength(1)
    expect(summaries[1].messages).toHaveLength(0)
    expect(summaries[1].messageCount).toBe(2)
    expect(summaries[1].preview).toContain('long history')
    const subagents = snapshotConversations([subagent, otherSubagent], 'active', (item) => item.parentId === 'active')
    expect(subagents[0].messages).toHaveLength(1)
    expect(subagents[1].messages).toHaveLength(0)
  })

  it('retains collaboration notice identifiers without retaining every message', () => {
    const source = conversation('notice', [
      { id: 'notice-1', role: 'system', text: '协作回传：完成', status: 'completed', createdAt: '2026-01-01T00:00:00.000Z', tools: [] },
    ])
    const [summary] = snapshotConversations([source], null)
    expect(summary.messages).toEqual([])
    expect(summary.collaborationNoticeIds).toEqual(['notice-1'])
  })
})
