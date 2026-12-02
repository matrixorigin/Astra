import type { BrowserWindow } from 'electron'
import { describe, expect, it, vi } from 'vitest'
import type { Approval, AstraEvent, Conversation, DesktopSnapshot, MessageStreamDelta } from '../src/shared/types'
import { DesktopIpc } from '../src/main/desktop-ipc'
import { acceptSnapshot, applyMessageDelta } from '../src/renderer/streamed-messages'

vi.mock('electron', () => ({ ipcMain: {} }))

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
  it('publishes an approval snapshot before a concurrent text delta can supersede it', async () => {
    let current = snapshot()
    const delivery: string[] = []
    const window = {
      isDestroyed: () => false,
      webContents: {
        send(channel: string, payload: DesktopSnapshot | AstraEvent) {
          delivery.push(channel)
          current = channel === 'astra:snapshot'
            ? acceptSnapshot(current, payload as DesktopSnapshot)
            : applyMessageDelta(current, payload as AstraEvent)!
        },
      },
    } as unknown as BrowserWindow
    const ipc = new DesktopIpc(() => window)
    current = ipc.versionSnapshot(current, false)
    const approval = { id: 'approval', conversationId: 'chat' } as Approval

    const publish = (async () => {
      await Promise.resolve()
      ipc.versionSnapshot({ ...snapshot(), approvals: [approval] }, true)
    })()
    queueMicrotask(() => ipc.publishAstraEvent('chat', 'item/agentMessage/delta', {}, {
      messageId: 'response', updatedAt: now, offset: 0, text: 'Hello',
    }))
    await publish

    expect(delivery).toEqual(['astra:snapshot', 'astra:event'])
    expect(current.approvals).toEqual([approval])
    expect(current.conversations[0].messages[1].text).toBe('Hello')
  })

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
