import type { Conversation, TokenUsage } from './types'

export type UsageRange = 'today' | '7d' | '30d' | 'all'

export type UsageTotals = TokenUsage & { total: number }

export type UsageModel = UsageTotals & {
  model: string
  records: number
}

export type UsageDay = UsageTotals & {
  date: string
  label: string
  records: number
}

export type UsageConversation = UsageTotals & {
  id: string
  title: string
  workspaceId: string
  model: string
  updatedAt: string
  records: number
}

export type UsageSummary = {
  totals: UsageTotals
  recordCount: number
  assistantCount: number
  conversationCount: number
  models: UsageModel[]
  days: UsageDay[]
  conversations: UsageConversation[]
}

export type UsageOptions = {
  range: UsageRange
  workspaceId?: string
  now?: Date
}

function startOfDay(date: Date): Date {
  return new Date(date.getFullYear(), date.getMonth(), date.getDate())
}

function shiftDays(date: Date, amount: number): Date {
  const shifted = new Date(date)
  shifted.setDate(shifted.getDate() + amount)
  return shifted
}

function rangeStart(range: UsageRange, now: Date): Date | null {
  const today = startOfDay(now)
  if (range === 'today') return today
  if (range === '7d') return shiftDays(today, -6)
  if (range === '30d') return shiftDays(today, -29)
  return null
}

function dateKey(date: Date): string {
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}-${String(date.getDate()).padStart(2, '0')}`
}

function emptyTotals(): UsageTotals {
  return { input: 0, output: 0, total: 0 }
}

function addUsage(target: UsageTotals, usage: TokenUsage): void {
  target.input += usage.input
  target.output += usage.output
  target.total += usage.input + usage.output
}

export function summarizeUsage(conversations: Conversation[], options: UsageOptions): UsageSummary {
  const now = options.now || new Date()
  const start = rangeStart(options.range, now)
  const today = startOfDay(now)
  const modelMap = new Map<string, UsageModel>()
  const conversationMap = new Map<string, {
    usage: UsageTotals
    models: Set<string>
    records: number
    conversation: Conversation
  }>()
  const dayMap = new Map<string, UsageDay>()
  const trendStart = options.range === 'all' ? shiftDays(today, -29) : start
  if (trendStart) {
    for (let date = new Date(trendStart); date <= today; date = shiftDays(date, 1)) {
      dayMap.set(dateKey(date), {
        date: dateKey(date),
        label: date.toLocaleDateString('zh-CN', { month: 'numeric', day: 'numeric' }),
        ...emptyTotals(),
        records: 0,
      })
    }
  }

  let recordCount = 0
  let assistantCount = 0
  const totals = emptyTotals()
  for (const conversation of conversations) {
    if (options.workspaceId && conversation.workspaceId !== options.workspaceId) continue
    for (const message of conversation.messages) {
      if (message.role !== 'assistant') continue
      const timestamp = new Date(message.createdAt)
      if (Number.isNaN(timestamp.getTime()) || (start && timestamp < start)) continue
      if (message.status === 'completed') assistantCount += 1
      if (!message.usage) continue
      const input = Number.isFinite(message.usage.input) ? Math.max(0, message.usage.input) : 0
      const output = Number.isFinite(message.usage.output) ? Math.max(0, message.usage.output) : 0
      const usage = { input, output }
      const model = message.model || conversation.model || '未知模型'
      recordCount += 1
      addUsage(totals, usage)

      const modelUsage = modelMap.get(model) || { model, ...emptyTotals(), records: 0 }
      addUsage(modelUsage, usage)
      modelUsage.records += 1
      modelMap.set(model, modelUsage)

      const conversationUsage = conversationMap.get(conversation.id) || {
        usage: emptyTotals(),
        models: new Set<string>(),
        records: 0,
        conversation,
      }
      addUsage(conversationUsage.usage, usage)
      conversationUsage.models.add(model)
      conversationUsage.records += 1
      conversationMap.set(conversation.id, conversationUsage)

      const day = dayMap.get(dateKey(timestamp))
      if (day) {
        addUsage(day, usage)
        day.records += 1
      }
    }
  }

  const models = [...modelMap.values()].sort((a, b) => b.total - a.total)
  const conversationsWithUsage = [...conversationMap.values()]
    .map(({ usage, models: conversationModels, records, conversation }): UsageConversation => {
      const names = [...conversationModels]
      return {
        id: conversation.id,
        title: conversation.title || '未命名会话',
        workspaceId: conversation.workspaceId,
        model: names.length > 1 ? `${names[0]} +${names.length - 1}` : names[0],
        updatedAt: conversation.updatedAt,
        records,
        ...usage,
      }
    })
    .sort((a, b) => b.total - a.total)

  return {
    totals,
    recordCount,
    assistantCount,
    conversationCount: conversationsWithUsage.length,
    models,
    days: [...dayMap.values()],
    conversations: conversationsWithUsage,
  }
}

export function usageCoverage(summary: UsageSummary): number {
  if (summary.assistantCount === 0) return 0
  return Math.min(100, Math.round(summary.recordCount / summary.assistantCount * 100))
}
