import type { Conversation, ConversationContextState, ModelInfo } from '@shared/types'

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function numberValue(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : undefined
}

function stringNumberValue(value: unknown): number | undefined {
  if (typeof value !== 'string' || !value) return undefined
  const parsed = Number(value)
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined
}

function numeric(value: Record<string, unknown>, ...keys: string[]): number | undefined {
  for (const key of keys) {
    const parsed = numberValue(value[key]) || stringNumberValue(value[key])
    if (parsed !== undefined) return parsed
  }
  return undefined
}

function text(value: Record<string, unknown>, ...keys: string[]): string | undefined {
  for (const key of keys) {
    const current = value[key]
    if (typeof current === 'string' && current) return current
  }
  return undefined
}

export function contextLimitsForModel(model: ModelInfo | undefined): Pick<ConversationContextState, 'contextWindow' | 'effectiveInputLimit'> {
  const contextWindow = model?.contextWindow || 0
  const effectiveInputLimit = contextWindow && model?.maxCompletionTokens
    ? Math.max(0, contextWindow - model.maxCompletionTokens)
    : contextWindow
  return { contextWindow, effectiveInputLimit }
}

export function seedConversationContext(
  conversation: Conversation,
  model: ModelInfo | undefined,
  includedFiles: readonly string[],
  now = new Date(),
): void {
  const limits = contextLimitsForModel(model)
  const existing = conversation.context
  conversation.context = {
    ...existing,
    contextWindow: limits.contextWindow || existing?.contextWindow || 0,
    effectiveInputLimit: existing?.measuredAt
      ? existing.effectiveInputLimit
      : limits.effectiveInputLimit || existing?.effectiveInputLimit || 0,
    includedFiles: [...new Set(includedFiles)],
    updatedAt: now.toISOString(),
  }
}

export function applyModelContextChange(
  conversation: Conversation,
  model: ModelInfo | undefined,
  now = new Date(),
): void {
  const limits = contextLimitsForModel(model)
  const existing = conversation.context
  conversation.context = {
    contextWindow: limits.contextWindow,
    effectiveInputLimit: limits.effectiveInputLimit,
    includedFiles: existing?.includedFiles || [],
    updatedAt: now.toISOString(),
    ...(existing?.lastCompactedAt ? { lastCompactedAt: existing.lastCompactedAt } : {}),
  }
}

export function parseRuntimeFeedbackContext(
  params: Record<string, unknown>,
  now = new Date(),
): Omit<ConversationContextState, 'updatedAt' | 'includedFiles'> | null {
  const feedback = record(params.runtimeFeedback) || record(params.runtime_feedback)
  const context = record(feedback?.context)
  const tokenBudget = record(feedback?.token_budget) || record(feedback?.tokenBudget)
  const usedTokens = context ? numeric(context, 'estimated_input_tokens', 'estimatedInputTokens') : undefined
  const contextWindow = context ? numeric(context, 'model_context_window_tokens', 'modelContextWindowTokens') : undefined
  const effectiveInputLimit = context ? numeric(context, 'effective_input_limit_tokens', 'effectiveInputLimitTokens') : undefined
  if (usedTokens === undefined && contextWindow === undefined && effectiveInputLimit === undefined) return null
  const measuredAt = now.toISOString()
  return {
    contextWindow: contextWindow || 0,
    effectiveInputLimit: effectiveInputLimit || 0,
    usedTokens,
    estimatedInputTokens: usedTokens,
    estimatedCacheEligibleTokens: context ? numeric(context, 'estimated_cache_eligible_tokens', 'estimatedCacheEligibleTokens') : undefined,
    tokenPressure: context ? numeric(context, 'token_pressure', 'tokenPressure') : undefined,
    compactionTier: context ? text(context, 'compaction_tier', 'compactionTier') : undefined,
    compressionTriggered: tokenBudget
      ? tokenBudget.compression_triggered === true || tokenBudget.compressionTriggered === true
      : context?.compression_triggered === true || context?.compressionTriggered === true,
    measuredAt,
  }
}

export function mergeRuntimeContext(
  conversation: Conversation,
  feedback: Omit<ConversationContextState, 'updatedAt' | 'includedFiles'>,
  now = new Date(),
): void {
  const existing = conversation.context
  conversation.context = {
    ...existing,
    ...feedback,
    contextWindow: feedback.contextWindow || existing?.contextWindow || 0,
    effectiveInputLimit: feedback.effectiveInputLimit || existing?.effectiveInputLimit || 0,
    includedFiles: existing?.includedFiles || [],
    updatedAt: now.toISOString(),
  }
}

export function parseSavedContinuation(stdout: string, expectedSessionId: string): { sessionId: string; compactionGeneration: number } {
  let value: unknown
  try {
    value = JSON.parse(stdout)
  } catch {
    throw new Error('Astra 没有返回有效的压缩续接。')
  }
  const result = record(value)
  const sessionId = result ? text(result, 'session_id', 'sessionId') : undefined
  if (sessionId !== expectedSessionId) throw new Error('Astra 返回的压缩续接与当前会话不一致。')
  return {
    sessionId,
    compactionGeneration: result ? numeric(result, 'compaction_generation', 'compactionGeneration') || 0 : 0,
  }
}
