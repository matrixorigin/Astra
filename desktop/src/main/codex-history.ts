import { stat } from 'node:fs/promises'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { ChatMessage, ToolCall } from '@shared/types'
import type { ParsedCodexJournal } from './codex-journal'

type JsonRecord = Record<string, unknown>

export interface CodexHistoryFingerprint {
  count: number
  revision: number
  createdAt: number
}

export async function readCodexHistoryFingerprint(databasePath: string): Promise<Map<string, string>> {
  if (!await fileExists(databasePath)) return new Map()
  return withHistoryDatabase(databasePath, (database) => {
    const rows = database.prepare(`
      select thread_id, count(*) as count, max(updated_at_ordinal) as revision, max(created_at_ms) as created_at
      from thread_items group by thread_id
    `).all() as unknown as Array<Record<string, unknown>>
    return new Map(rows.map((row) => [String(row.thread_id), `${row.count}:${row.revision}:${row.created_at}`]))
  })
}

export async function readCodexHistoryThread(
  databasePath: string,
  threadId: string,
  fallback: { title: string; model: string; createdAt: string; updatedAt: string },
): Promise<ParsedCodexJournal | null> {
  if (!await fileExists(databasePath)) return null
  return withHistoryDatabase(databasePath, (database) => {
    const rows = database.prepare(`
      select item_id, item_type, item_json, created_at_ms, rollout_ordinal
      from thread_items where thread_id = ? order by rollout_ordinal
    `).all(threadId) as unknown as Array<Record<string, unknown>>
    const messages: ChatMessage[] = []
    const tools = new Map<string, ToolCall>()
    let pendingTools: ToolCall[] = []
    let currentAssistant: ChatMessage | null = null
    let createdAt = fallback.createdAt
    let updatedAt = fallback.updatedAt
    let model = fallback.model

    for (const row of rows) {
      let item: JsonRecord
      try {
        item = JSON.parse(String(row.item_json)) as JsonRecord
      } catch {
        continue
      }
      const timestamp = new Date(numberValue(row.created_at_ms) || Date.parse(updatedAt)).toISOString()
      updatedAt = timestamp
      const id = stringValue(item.id) || stringValue(row.item_id) || `${threadId}-${messages.length}`
      const status = stringValue(item.status)
      if (item.type === 'userMessage') {
        const text = contentText(item.content)
        if (!text || isContextOnly(text)) continue
        messages.push({ id, role: 'user', text, createdAt: timestamp, status: 'completed', tools: [] })
        currentAssistant = null
        continue
      }
      if (item.type === 'agentMessage') {
        const message: ChatMessage = {
          id,
          role: 'assistant',
          text: stringValue(item.text) || '',
          createdAt: timestamp,
          status: status === 'failed' ? 'failed' : status === 'interrupted' ? 'interrupted' : 'completed',
          tools: pendingTools,
          model,
        }
        pendingTools = []
        currentAssistant = message
        messages.push(message)
        continue
      }
      const tool = historyTool(item, id)
      if (!tool) continue
      tools.set(tool.id, tool)
      if (currentAssistant) currentAssistant.tools.push(tool)
      else pendingTools.push(tool)
    }

    if (pendingTools.length > 0) {
      messages.push({ id: `${threadId}-${messages.length}-tools`, role: 'assistant', text: '', createdAt: updatedAt, status: 'completed', tools: pendingTools })
    }
    for (const tool of tools.values()) {
      if (tool.status === 'running') tool.status = 'failed'
    }
    if (messages.length === 0) return null
    return {
      title: fallback.title || messages.find((message) => message.role === 'user')?.text.slice(0, 80) || 'Codex conversation',
      model,
      createdAt: messages[0]?.createdAt || createdAt,
      updatedAt: messages.at(-1)?.createdAt || updatedAt,
      messages,
    }
  })
}

function withHistoryDatabase<T>(databasePath: string, read: (database: DatabaseSync) => T): T {
  const database = new DatabaseSync(databasePath, { readOnly: true })
  try {
    return read(database)
  } finally {
    database.close()
  }
}

function historyTool(item: JsonRecord, id: string): ToolCall | null {
  const type = stringValue(item.type)
  const names: Record<string, string> = {
    commandExecution: 'command_execution',
    mcpToolCall: 'mcp_tool_call',
    fileChange: 'apply_patch',
    webSearch: 'web_search',
    imageView: 'view_image',
    imageGeneration: 'image_generation',
    subAgentActivity: 'subagent',
    collabAgentToolCall: 'collab_agent_tool_call',
    functionCallOutput: 'function_call_output',
  }
  const name = names[type || ''] || (stringValue(item.name) ? 'function_call' : '')
  if (!name) return null
  const raw = item.arguments ?? item.command ?? item.query ?? item.changes ?? item.prompt ?? item.result ?? item.output
  const description = typeof raw === 'string' ? raw : JSON.stringify(raw ?? '')
  const status = stringValue(item.status)
  const tool: ToolCall = {
    id,
    name,
    description: description.slice(0, 180),
    status: status === 'failed' ? 'failed' : status === 'running' || status === 'inProgress' ? 'running' : 'completed',
    durationMs: numberValue(item.durationMs) ?? undefined,
  }
  if (item.error) tool.status = 'failed'
  return tool
}

function contentText(content: unknown): string {
  if (typeof content === 'string') return content.trim()
  if (!Array.isArray(content)) return ''
  return content.flatMap((value) => {
    const block = asRecord(value)
    if (!block) return []
    if (block.type === 'input_text' || block.type === 'output_text' || block.type === 'text') {
      const text = stringValue(block.text)
      return text ? [text] : []
    }
    if (block.type === 'input_image' || block.type === 'image') return ['[图片]']
    return []
  }).join('\n').trim()
}

function isContextOnly(text: string): boolean {
  return /^<(environment_context|user_instructions|external_codex_apps_open_page|turn_aborted)>/.test(text)
}

async function fileExists(filePath: string): Promise<boolean> {
  try {
    return (await stat(path.resolve(filePath))).isFile()
  } catch {
    return false
  }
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
