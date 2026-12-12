import { readFile, readdir, stat } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import type { ChatMessage, Conversation, ToolCall } from '@shared/types'

export interface AstraJournal {
  id: string
  title: string
  model: string
  createdAt: string
  updatedAt: string
  messages: ChatMessage[]
  sourcePath: string
}

export function extendConversationFromJournal(conversation: Conversation, journal: AstraJournal): boolean {
  const existing = conversation.messages.filter((message) => (
    message.role !== 'system' && message.status !== 'queued' && message.status !== 'streaming'
  ))
  if (existing.length >= journal.messages.length || !existing.every((message, index) => (
    message.role === journal.messages[index].role && message.text === journal.messages[index].text
  ))) return false

  const additions = journal.messages.slice(existing.length)
  const localIds = new Set(conversation.messages.map((message) => message.id))
  if (additions.some((message) => localIds.has(message.id))) return false
  // Keep the local messages, including checkpoint anchors and drafts, intact.
  let insertAt = conversation.messages.length
  while (conversation.messages[insertAt - 1]?.status === 'queued') insertAt -= 1
  conversation.messages.splice(insertAt, 0, ...additions)
  if (journal.updatedAt > conversation.updatedAt) conversation.updatedAt = journal.updatedAt
  return true
}

export function astraSessionsRoot(): string {
  return path.join(process.env.ASTRA_LOCAL_STATE_ROOT?.trim() || path.join(os.homedir(), '.astra'), 'sessions', 'v1')
}

export function isAstraJournalPath(filePath: string): boolean {
  const segments = path.relative(astraSessionsRoot(), filePath).split(path.sep)
  return segments.length === 4 && segments[0] === 'users' && segments[2] === 'sessions' && segments[3].endsWith('.jsonl')
}

export async function findAstraJournal(sessionId: string): Promise<string | null> {
  const usersRoot = path.join(astraSessionsRoot(), 'users')
  let users: string[]
  try {
    users = await readdir(usersRoot)
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
    return null
  }
  for (const user of users) {
    const candidate = path.join(usersRoot, user, 'sessions', `${path.basename(sessionId)}.jsonl`)
    try {
      if (!(await stat(candidate)).isFile()) throw new Error('Astra journal is not a regular file.')
      return candidate
    } catch (error) {
      if (!['ENOENT', 'ENOTDIR'].includes((error as NodeJS.ErrnoException).code || '')) throw error
    }
  }
  return null
}

export async function listAstraJournals(): Promise<string[]> {
  const usersRoot = path.join(astraSessionsRoot(), 'users')
  const files: Array<{ filePath: string; mtimeMs: number }> = []
  let users: string[]
  try {
    users = await readdir(usersRoot)
  } catch {
    return []
  }
  for (const user of users) {
    const sessionsRoot = path.join(usersRoot, user, 'sessions')
    let entries: string[]
    try {
      entries = await readdir(sessionsRoot)
    } catch {
      continue
    }
    for (const entry of entries) {
      if (!entry.endsWith('.jsonl')) continue
      const filePath = path.join(sessionsRoot, entry)
      try {
        const info = await stat(filePath)
        if (info.isFile()) files.push({ filePath, mtimeMs: info.mtimeMs })
      } catch {
        continue
      }
    }
  }
  return files.sort((a, b) => b.mtimeMs - a.mtimeMs).map((entry) => entry.filePath)
}

export function resolveAstraJournalSelection(available: string[], selected: unknown): string[] {
  if (!Array.isArray(selected) || selected.some((item) => typeof item !== 'string')) {
    throw new Error('请选择要导入的 Astra 会话。')
  }
  const selectedPaths = new Set(selected)
  return available.filter((filePath) => selectedPaths.has(filePath))
}

export async function readAstraJournal(
  filePath: string,
  { strict = false, includeEmptySession = false } = {},
): Promise<AstraJournal | null> {
  let raw: string
  try {
    raw = await readFile(filePath, 'utf8')
  } catch (error) {
    if (strict) throw error
    return null
  }

  const id = path.basename(filePath, '.jsonl')
  const messages: ChatMessage[] = []
  const usageByTurn = new Map<number, { input: number; output: number }>()
  let createdAt = new Date(0).toISOString()
  let updatedAt = createdAt
  let title = `Astra ${id.slice(0, 8)}`
  let model = 'deepseek-v4.1-flash'
  let sawCompleteTurn = false
  let sawMatchingHeader = false
  let sawOtherEvent = false

  for (const line of raw.split(/\r?\n/)) {
    if (!line.trim()) continue
    let event: Record<string, unknown> | null
    try {
      event = record(JSON.parse(line))
    } catch (error) {
      if (strict) throw error
      continue
    }
    if (!event) {
      if (strict) throw new Error('Invalid Astra journal event.')
      continue
    }
    if (event.type === 'session_start' && event.session_id === id) sawMatchingHeader = true
    else sawOtherEvent = true
    const timestamp = stringValue(event.ts) || new Date().toISOString()
    if (timestamp) {
      if (createdAt.startsWith('1970-')) createdAt = timestamp
      updatedAt = timestamp
    }

    if (event.type === 'pipeline_feedback') {
      const turn = numberValue(event.turn)
      const metadata = record(event.metadata)
      const runtime = record(metadata?.runtime_feedback)
      const usage = record(runtime?.run_usage)
      if (turn !== null && usage) {
        const current = usageByTurn.get(turn) || { input: 0, output: 0 }
        current.input += numberValue(usage.prompt) ?? 0
        current.output += numberValue(usage.completion) ?? 0
        usageByTurn.set(turn, current)
      }
      continue
    }

    if (event.type === 'turn') {
      sawCompleteTurn = true
      const turn = numberValue(event.turn)
      const usage = turn === null ? undefined : usageByTurn.get(turn)
      if (turn !== null) usageByTurn.delete(turn)
      const userInput = stringValue(event.user_input)
      const assistantOutput = stringValue(event.assistant_output)
      const turnModel = stringValue(event.model)
      if (turnModel) model = turnModel
      if (userInput) {
        messages.push(message(`${id}-${messages.length + 1}-user`, 'user', userInput, timestamp))
        if (title.startsWith('Astra ')) title = userInput.slice(0, 80)
      }
      const tools: ToolCall[] = []
      for (const rawCall of Array.isArray(event.tool_calls) ? event.tool_calls : []) {
        const call = record(rawCall)
        if (!call) continue
        const name = stringValue(call.name) || 'tool'
        const args = stringValue(call.args_full)
        tools.push({
          id: stringValue(call.tool_call_id) || `${id}-tool-${tools.length + 1}`,
          name,
          description: toolDescription(args),
          status: call.ok === false ? 'failed' : 'completed',
          durationMs: typeof call.ms === 'number' ? call.ms : undefined,
        })
      }
      if (assistantOutput || tools.length > 0) {
        messages.push({
          ...message(`${id}-${messages.length + 1}-assistant`, 'assistant', assistantOutput || '', timestamp, turnModel || model),
          tools,
          usage: usage ? { input: usage.input, output: usage.output } : undefined,
        })
      }
      continue
    }

    if (event.type !== 'transcript_item' || sawCompleteTurn) continue
    const transcript = record(event.transcript_item)
    const item = record(transcript?.message)
    const role = item?.role
    const content = stringValue(item?.content)
    if ((role !== 'user' && role !== 'assistant') || !content) continue
    messages.push(message(`${id}-${messages.length + 1}-${role}`, role, content, timestamp))
  }

  if (messages.length === 0 && !(includeEmptySession && sawMatchingHeader && !sawOtherEvent)) return null
  return { id, title, model, createdAt, updatedAt, messages, sourcePath: filePath }
}

function message(id: string, role: 'user' | 'assistant', text: string, createdAt: string, model?: string): ChatMessage {
  return { id, role, text, createdAt, status: 'completed', tools: [], ...(model ? { model } : {}) }
}

function toolDescription(raw: string | null): string {
  if (!raw) return ''
  try {
    const value = JSON.parse(raw) as Record<string, unknown>
    return stringValue(value.command) || stringValue(value.description) || raw.slice(0, 160)
  } catch {
    return raw.slice(0, 160)
  }
}

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' && value ? value : null
}

function numberValue(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}
