import { describe, expect, it } from 'vitest'
import type { Conversation } from '@shared/types'
import { canRestartUnrestorableThread, codexContinuationPrompt, findEmptyConversation, normalizeEmptyConversations, sideTaskContinuationPrompt } from '../src/main/conversation-context'

function conversation(messages: Conversation['messages']): Conversation {
  return {
    id: 'codex:test',
    workspaceId: 'workspace',
    title: 'Imported conversation',
    model: 'test',
    messages,
    createdAt: '2026-11-26T00:00:00.000Z',
    updatedAt: '2026-11-26T00:00:00.000Z',
    source: 'codex',
  }
}

function message(id: string, role: 'user' | 'assistant', text: string): Conversation['messages'][number] {
  return { id, role, text, createdAt: '2026-11-26T00:00:00.000Z', status: 'completed', tools: [] }
}

describe('Unrestorable thread recovery', () => {
  it('recognizes missing canonical server state', () => {
    expect(canRestartUnrestorableThread('selected Server session has no restorable canonical state')).toBe(true)
  })

  it('recognizes a server session that no longer exists', () => {
    expect(canRestartUnrestorableThread('Explicit session missing cannot be resumed: the server reports it does not exist.')).toBe(true)
  })

  it('recognizes a missing session from older supported CLIs', () => {
    expect(canRestartUnrestorableThread('Session not found')).toBe(true)
  })

  it('does not restart for authentication or ambiguous restore failures', () => {
    expect(canRestartUnrestorableThread('The session could not be restored.')).toBe(false)
    expect(canRestartUnrestorableThread('resume authentication failed')).toBe(false)
    expect(canRestartUnrestorableThread('permission denied')).toBe(false)
  })
})

describe('Codex continuation context', () => {
  it('includes recent history and the new user message', () => {
    const prompt = codexContinuationPrompt(conversation([
      message('1', 'user', 'Remember the project constraint.'),
      message('2', 'assistant', 'I will use the constraint.'),
    ]), 'Continue from here.')

    expect(prompt).toContain('<conversation_history>')
    expect(prompt).toContain('Remember the project constraint.')
    expect(prompt).toContain('Continue from here.')
    expect(prompt).toContain('<new_user_message>')
  })

  it('drops older history when the context exceeds the limit', () => {
    const prompt = codexContinuationPrompt(conversation([
      message('old', 'user', `OLD_${'x'.repeat(50_000)}`),
      message('new', 'user', 'LATEST_CONTEXT'),
    ]), 'Next question.')

    expect(prompt).toContain('较早历史已省略')
    expect(prompt).toContain('LATEST_CONTEXT')
    expect(prompt).not.toContain('OLD_')
    expect(prompt.length).toBeLessThan(52_000)
  })

  it('does not fabricate context for metadata-only conversations', () => {
    expect(codexContinuationPrompt(conversation([]), 'Hello')).toBe('Hello')
  })
})

describe('side task context', () => {
  it('seeds a new task from the parent conversation without changing the parent', () => {
    const parent = conversation([
      message('1', 'user', 'Parent constraint: keep the API stable.'),
      message('2', 'assistant', 'Understood.'),
    ])
    const prompt = sideTaskContinuationPrompt(parent, 'Implement the side task.')
    expect(prompt).toContain('侧边任务')
    expect(prompt).toContain('Parent constraint: keep the API stable.')
    expect(prompt).toContain('Implement the side task.')
    expect(parent.messages).toHaveLength(2)
  })
})

describe('empty conversation reuse', () => {
  it('prefers the active empty native conversation in the same workspace', () => {
    const active = { ...conversation([]), id: 'active', source: 'astra' as const }
    const older = { ...conversation([]), id: 'older', source: 'astra' as const }
    const imported = { ...conversation([]), id: 'codex:empty' }
    expect(findEmptyConversation([imported, older, active], 'workspace', 'active', new Set())).toBe(active)
  })

  it('ignores busy, imported, unavailable, and other-workspace conversations', () => {
    const busy = { ...conversation([]), id: 'busy', source: 'astra' as const }
    const unavailable = { ...conversation([]), id: 'unavailable', source: 'astra' as const, resumeUnavailable: true }
    const other = { ...conversation([]), id: 'other', workspaceId: 'other-workspace', source: 'astra' as const }
    expect(findEmptyConversation([busy, unavailable, other, conversation([])], 'workspace', null, new Set(['busy']))).toBeUndefined()
  })

  it('ignores archived empty native conversations', () => {
    const archived = { ...conversation([]), id: 'archived', source: 'astra' as const, archivedAt: '2026-11-26T00:00:00.000Z' }
    expect(findEmptyConversation([archived], 'workspace', 'archived', new Set())).toBeUndefined()
  })

  it('does not reuse or remove an empty scheduled conversation before its turn starts', () => {
    const scheduled = {
      ...conversation([]),
      id: 'scheduled-run',
      source: 'astra' as const,
      scheduledTaskId: 'task',
      scheduledRunId: 'scheduled-run',
    }
    expect(findEmptyConversation([scheduled], 'workspace', scheduled.id, new Set())).toBeUndefined()
    const result = normalizeEmptyConversations([scheduled], {
      model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: scheduled.id,
    }, new Set())
    expect(result.conversations).toEqual([scheduled])
    expect(result.removed).toBe(0)
  })

  it('keeps one empty native conversation per workspace and removes empty imports', () => {
    const active = { ...conversation([]), id: 'active', source: 'astra' as const }
    const duplicate = { ...conversation([]), id: 'duplicate', source: 'astra' as const }
    const imported = { ...conversation([]), id: 'codex:empty' }
    const populated = { ...conversation([message('1', 'user', 'Keep')]), id: 'populated', source: 'astra' as const }
    const result = normalizeEmptyConversations([imported, duplicate, populated, active], {
      model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: 'active',
    }, new Set())
    expect(result.conversations.map((item) => item.id)).toEqual(['populated', 'active'])
    expect(result.removed).toBe(2)
    expect(result.settings.activeConversationId).toBe('active')
  })
})
