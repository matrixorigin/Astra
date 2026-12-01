import { describe, expect, it } from 'vitest'
import type { AstraEvent, Conversation, DesktopSnapshot, MessageStreamDelta } from '../src/shared/types'
import { acceptSnapshot, applyMessageDelta } from '../src/renderer/streamed-messages'

const now = '2026-12-01T10:00:00.000Z'

function snapshot(): DesktopSnapshot {
  const conversation: Conversation = {
    id: 'chat', workspaceId: 'workspace', title: 'Test', model: 'test',
    messages: [
      { id: 'history', role: 'user', text: 'z'.repeat(4000), createdAt: now, status: 'completed', tools: [] },
      { id: 'response', role: 'assistant', text: '', createdAt: now, status: 'streaming', tools: [], steps: [] },
    ],
    createdAt: now, updatedAt: now,
  }
  return {
    conversations: [conversation],
    settings: { activeConversationId: 'chat' },
    quietConversationIds: ['chat'],
    revision: 1,
  } as DesktopSnapshot
}

function event(delta: Partial<MessageStreamDelta> & { revision: number }): AstraEvent {
  return {
    conversationId: 'chat',
    method: 'item/agentMessage/delta',
    params: {},
    messageDelta: { messageId: 'response', updatedAt: now, offset: 0, text: 'x', ...delta },
  }
}

describe('desktop message deltas', () => {
  it('renders a long response without refreshing the history between increments', () => {
    const initial = snapshot()
    let current: DesktopSnapshot | null = initial
    for (let index = 0; index < 2_048; index += 1) {
      current = applyMessageDelta(current, event({ revision: index + 2, offset: index }))
    }
    const [history, response] = current!.conversations[0].messages
    expect(history).toBe(initial.conversations[0].messages[0])
    expect(response.text).toBe('x'.repeat(2_048))
    expect(current!.quietConversationIds).toEqual([])
    expect(acceptSnapshot(current, initial)).toBe(current)
    expect(applyMessageDelta(current, event({ revision: 2_049, offset: 2_047 }))).toBe(current)
  })

  it('extends a reasoning step once and prefers a newer authoritative snapshot', () => {
    const step = { id: 'reason', kind: 'thinking' as const, title: 'Thinking', detail: 'first', status: 'running' as const, startedAt: now }
    const first = applyMessageDelta(snapshot(), event({ revision: 2, steps: [step], stepId: step.id, text: 'first' }))!
    const second = applyMessageDelta(first, event({ revision: 3, stepId: step.id, offset: 5, text: ' next' }))!
    expect(second.conversations[0].messages[1].steps?.[0].detail).toBe('first next')
    const final = { ...snapshot(), revision: 4 }
    expect(acceptSnapshot(second, final)).toBe(final)
    expect(applyMessageDelta(final, event({ revision: 3, stepId: step.id, offset: 5, text: ' next' }))).toBe(final)
  })
})
