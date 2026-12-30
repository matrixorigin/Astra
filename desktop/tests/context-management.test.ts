import { describe, expect, it } from 'vitest'
import {
  applyModelContextChange,
  contextLimitsForModel,
  mergeRuntimeContext,
  parseRuntimeFeedbackContext,
  parseSavedContinuation,
  seedConversationContext,
} from '../src/main/runtime-context'
import type { Conversation, ModelInfo } from '../src/shared/types'

const model: ModelInfo = {
  name: 'model-a',
  description: 'model',
  contextWindow: 100_000,
  maxCompletionTokens: 20_000,
  reasoningEfforts: ['low', 'medium'],
  active: true,
}

function conversation(): Conversation {
  return {
    id: 'conversation-1',
    workspaceId: 'workspace-1',
    title: 'conversation',
    model: model.name,
    messages: [],
    createdAt: '2026-11-27T01:00:00.000Z',
    updatedAt: '2026-11-27T01:00:00.000Z',
  }
}

describe('runtime context', () => {
  it('validates the saved continuation belongs to the current session', () => {
    expect(parseSavedContinuation(JSON.stringify({ session_id: 'conversation-1', compaction_generation: 3 }), 'conversation-1')).toEqual({
      sessionId: 'conversation-1',
      compactionGeneration: 3,
    })
    expect(() => parseSavedContinuation(JSON.stringify({ session_id: 'other' }), 'conversation-1')).toThrow('与当前会话不一致')
    expect(() => parseSavedContinuation('not-json', 'conversation-1')).toThrow('有效的压缩续接')
  })

  it('derives the effective input limit from model limits', () => {
    expect(contextLimitsForModel(model)).toEqual({ contextWindow: 100_000, effectiveInputLimit: 80_000 })
    expect(contextLimitsForModel({ ...model, maxCompletionTokens: 0 })).toEqual({
      contextWindow: 100_000,
      effectiveInputLimit: 100_000,
    })
  })

  it('seeds request files without replacing the previous measured limits', () => {
    const current = conversation()
    const measuredAt = '2026-11-27T01:01:00.000Z'
    current.context = {
      contextWindow: 100_000,
      effectiveInputLimit: 80_000,
      usedTokens: 25_000,
      tokenPressure: 31.25,
      measuredAt,
      updatedAt: measuredAt,
      includedFiles: ['old.txt'],
    }
    seedConversationContext(current, model, ['old.txt', 'new.txt'], new Date('2026-11-27T01:02:00.000Z'))
    expect(current.context).toMatchObject({
      contextWindow: 100_000,
      effectiveInputLimit: 80_000,
      usedTokens: 25_000,
      measuredAt,
      includedFiles: ['old.txt', 'new.txt'],
      updatedAt: '2026-11-27T01:02:00.000Z',
    })
  })

  it('parses the App Server runtime feedback and keeps current request files', () => {
    const current = conversation()
    seedConversationContext(current, model, ['spec.md'], new Date('2026-11-27T01:00:00.000Z'))
    const feedback = parseRuntimeFeedbackContext({
      runtimeFeedback: {
        context: {
          estimated_input_tokens: '31250',
          model_context_window_tokens: 100_000,
          effective_input_limit_tokens: 80_000,
          estimated_cache_eligible_tokens: 12_000,
          token_pressure: 0.390625,
          compaction_tier: 'normal',
        },
        token_budget: { compression_triggered: true },
      },
    }, new Date('2026-11-27T01:01:00.000Z'))
    expect(feedback).toMatchObject({
      usedTokens: 31_250,
      contextWindow: 100_000,
      effectiveInputLimit: 80_000,
      estimatedCacheEligibleTokens: 12_000,
      tokenPressure: 0.390625,
      compactionTier: 'normal',
      compressionTriggered: true,
    })
    if (!feedback) throw new Error('feedback is required')
    mergeRuntimeContext(current, feedback, new Date('2026-11-27T01:01:00.000Z'))
    expect(current.context).toMatchObject({
      usedTokens: 31_250,
      effectiveInputLimit: 80_000,
      measuredAt: '2026-11-27T01:01:00.000Z',
      includedFiles: ['spec.md'],
    })
  })

  it('resets stale measurements when the model changes but keeps manual compaction time', () => {
    const current = conversation()
    current.context = {
      contextWindow: 100_000,
      effectiveInputLimit: 80_000,
      usedTokens: 25_000,
      tokenPressure: 31.25,
      measuredAt: '2026-11-27T01:01:00.000Z',
      updatedAt: '2026-11-27T01:01:00.000Z',
      compressionTriggered: true,
      lastCompactedAt: '2026-11-27T01:00:00.000Z',
      includedFiles: ['spec.md'],
    }
    applyModelContextChange(current, model, new Date('2026-11-27T01:02:00.000Z'))
    expect(current.context).toEqual({
      contextWindow: 100_000,
      effectiveInputLimit: 80_000,
      includedFiles: ['spec.md'],
      lastCompactedAt: '2026-11-27T01:00:00.000Z',
      updatedAt: '2026-11-27T01:02:00.000Z',
    })
  })
})
