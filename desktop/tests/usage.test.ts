import { describe, expect, it } from 'vitest'
import { summarizeUsage, usageCoverage } from '../src/shared/usage'
import type { ChatMessage, Conversation } from '../src/shared/types'

const now = new Date(2026, 10, 27, 12, 0, 0)

function assistant(id: string, createdAt: string, input: number, output: number, model?: string): ChatMessage {
  return { id, role: 'assistant', text: 'ok', createdAt, status: 'completed', tools: [], usage: { input, output }, ...(model ? { model } : {}) }
}

function conversation(id: string, workspaceId: string, messages: ChatMessage[], model = 'fallback-model'): Conversation {
  return {
    id,
    workspaceId,
    title: `Conversation ${id}`,
    model,
    messages,
    createdAt: messages[0]?.createdAt || now.toISOString(),
    updatedAt: messages.at(-1)?.createdAt || now.toISOString(),
  }
}

describe('token usage summary', () => {
  it('aggregates records by model, conversation and local day', () => {
    const conversations = [
      conversation('a', 'workspace-a', [
        assistant('1', new Date(2026, 10, 27, 9).toISOString(), 100, 20, 'model-a'),
        assistant('2', new Date(2026, 10, 26, 23).toISOString(), 50, 10),
      ]),
      conversation('b', 'workspace-b', [assistant('3', new Date(2026, 10, 27, 10).toISOString(), 25, 5, 'model-a')]),
    ]
    const summary = summarizeUsage(conversations, { range: '7d', now })
    expect(summary.totals).toEqual({ input: 175, output: 35, total: 210 })
    expect(summary.recordCount).toBe(3)
    expect(summary.conversationCount).toBe(2)
    expect(summary.models[0]).toMatchObject({ model: 'model-a', input: 125, output: 25, total: 150, records: 2 })
    expect(summary.models[1]).toMatchObject({ model: 'fallback-model', total: 60 })
    expect(summary.conversations[0]).toMatchObject({ id: 'a', total: 180, records: 2 })
    expect(summary.days).toHaveLength(7)
    expect(summary.days.at(-1)).toMatchObject({ input: 125, output: 25, total: 150, records: 2 })
  })

  it('filters today and workspace without treating missing usage as zero', () => {
    const missing: ChatMessage = { id: 'missing', role: 'assistant', text: '', createdAt: now.toISOString(), status: 'completed', tools: [] }
    const conversations = [
      conversation('a', 'workspace-a', [assistant('1', now.toISOString(), 10, 2), missing]),
      conversation('b', 'workspace-b', [assistant('2', now.toISOString(), 90, 9)]),
    ]
    const summary = summarizeUsage(conversations, { range: 'today', workspaceId: 'workspace-a', now })
    expect(summary.totals.total).toBe(12)
    expect(summary.recordCount).toBe(1)
    expect(summary.assistantCount).toBe(2)
    expect(usageCoverage(summary)).toBe(50)
    expect(summary.days).toHaveLength(1)
  })

  it('keeps all-time totals while limiting the trend to the latest 30 days', () => {
    const conversations = [conversation('old', 'workspace-a', [
      assistant('old', new Date(2026, 8, 1, 9).toISOString(), 1000, 100),
      assistant('new', now.toISOString(), 10, 1),
    ])]
    const summary = summarizeUsage(conversations, { range: 'all', now })
    expect(summary.totals.total).toBe(1111)
    expect(summary.days).toHaveLength(30)
    expect(summary.days.at(-1)?.total).toBe(11)
  })
})
