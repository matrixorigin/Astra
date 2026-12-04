import type { ChatMessage, ToolCall, TokenUsage } from '@shared/types'

export interface CodexJournalMeta {
  id: string
  title: string
  cwd: string
  model: string
  createdAt: string
  updatedAt: string
}

export interface ParsedCodexJournal {
  title: string
  model: string
  createdAt: string
  updatedAt: string
  messages: ChatMessage[]
}

type JsonRecord = Record<string, unknown>

export async function parseCodexJournal(
  lines: AsyncIterable<string>,
  meta: CodexJournalMeta,
): Promise<ParsedCodexJournal> {
  const messages: ChatMessage[] = []
  const tools = new Map<string, ToolCall>()
  let pendingTools: ToolCall[] = []
  let currentAssistant: ChatMessage | null = null
  let pendingUsage: TokenUsage | undefined
  let title = meta.title
  let model = meta.model
  let createdAt = meta.createdAt
  let updatedAt = meta.updatedAt

  for await (const line of lines) {
    if (!line) continue
    let record: JsonRecord
    try {
      record = JSON.parse(line) as JsonRecord
    } catch {
      continue
    }
    const timestamp = stringValue(record.timestamp) || updatedAt
    updatedAt = timestamp
    const payload = asRecord(record.payload)
    if (!payload) continue

    if (record.type === 'turn_context') {
      model = stringValue(payload.model) || model
      continue
    }
    if (record.type === 'token_usage_record') {
      const usage = asRecord(payload.usage)
      if (!usage) continue
      pendingUsage = {
        input: numberValue(usage.input_tokens) || 0,
        output: numberValue(usage.output_tokens) || 0,
      }
      if (currentAssistant) currentAssistant.usage = pendingUsage
      continue
    }
    if (record.type !== 'response_item') continue

    if (payload.type === 'message') {
      const role = payload.role
      if (role !== 'user' && role !== 'assistant') continue
      const text = messageText(payload.content)
      if (!text || (role === 'user' && isContextOnlyUserMessage(text))) continue
      if (role === 'user') {
        currentAssistant = null
        if (!title) title = text.slice(0, 80)
        messages.push({
          id: stringValue(payload.id) || `${meta.id}-${messages.length + 1}-user`,
          role,
          text,
          createdAt: timestamp,
          status: 'completed',
          tools: [],
        })
      } else {
        const message: ChatMessage = {
          id: stringValue(payload.id) || `${meta.id}-${messages.length + 1}-assistant`,
          role,
          text,
          createdAt: timestamp,
          status: 'completed',
          tools: pendingTools,
          usage: pendingUsage,
          model,
        }
        pendingTools = []
        pendingUsage = undefined
        currentAssistant = message
        messages.push(message)
      }
      continue
    }

    if (payload.type === 'function_call' || payload.type === 'custom_tool_call') {
      const callId = stringValue(payload.call_id) || stringValue(payload.id) || `${meta.id}-tool-${tools.size + 1}`
      const name = stringValue(payload.name) || 'tool'
      const tool: ToolCall = {
        id: callId,
        name,
        description: toolDescription(name, payload.arguments ?? payload.input),
        status: 'running',
      }
      tools.set(callId, tool)
      if (currentAssistant) currentAssistant.tools.push(tool)
      else pendingTools.push(tool)
      continue
    }

    if (payload.type === 'function_call_output' || payload.type === 'custom_tool_call_output') {
      const callId = stringValue(payload.call_id) || stringValue(payload.id)
      const tool = callId ? tools.get(callId) : undefined
      if (tool) tool.status = payload.is_error === true ? 'failed' : 'completed'
    }
  }

  if (pendingTools.length > 0) {
    messages.push({
      id: `${meta.id}-${messages.length + 1}-assistant`,
      role: 'assistant',
      text: '',
      createdAt: updatedAt,
      status: 'completed',
      tools: pendingTools,
      usage: pendingUsage,
    })
  }
  for (const tool of tools.values()) {
    if (tool.status === 'running') tool.status = 'failed'
  }
  if (messages.length === 0) return { title, model, createdAt, updatedAt, messages }
  return {
    title: title || messages.find((message) => message.role === 'user')?.text.slice(0, 80) || 'Codex conversation',
    model,
    createdAt: messages[0]?.createdAt || createdAt,
    updatedAt: messages.at(-1)?.createdAt || updatedAt,
    messages,
  }
}

function messageText(content: unknown): string {
  if (!Array.isArray(content)) return ''
  return content.flatMap((item) => {
    const block = asRecord(item)
    if (!block) return []
    if (block.type === 'input_text' || block.type === 'output_text') {
      const text = stringValue(block.text)
      return text ? [text] : []
    }
    if (block.type === 'input_image') return ['[图片]']
    return []
  }).join('\n').trim()
}

function isContextOnlyUserMessage(text: string): boolean {
  return /^<(environment_context|user_instructions|external_codex_apps_open_page|turn_aborted)>/.test(text.trim())
}

function toolDescription(name: string, raw: unknown): string {
  const value = asRecord(raw)
  if (value) {
    for (const key of ['command', 'description', 'query', 'path', 'url']) {
      const text = stringValue(value[key])
      if (text) return text.slice(0, 180)
    }
  }
  const text = typeof raw === 'string' ? raw : ''
  if (!text) return name
  try {
    const parsed = JSON.parse(text) as JsonRecord
    for (const key of ['command', 'description', 'query', 'path', 'url']) {
      const description = stringValue(parsed[key])
      if (description) return description.slice(0, 180)
    }
  } catch {
    return text.slice(0, 180)
  }
  return text.slice(0, 180)
}

function asRecord(value: unknown): JsonRecord | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as JsonRecord : null
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' && value ? value : null
}

function numberValue(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}
