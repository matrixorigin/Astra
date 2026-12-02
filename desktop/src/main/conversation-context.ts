import type { ChatMessage, Conversation, DesktopSnapshot } from '@shared/types'

const MAX_HISTORY_CHARS = 48_000

function messageContent(message: ChatMessage): string {
  const tools = message.tools.map((tool) => {
    const state = tool.status === 'completed' ? '已完成' : tool.status === 'failed' ? '失败' : '进行中'
    return `工具 ${tool.name}（${state}）${tool.description ? `：${tool.description}` : ''}`
  })
  return [message.text.trim(), ...tools].filter(Boolean).join('\n')
}

export function codexContinuationPrompt(conversation: Conversation, prompt: string): string {
  const entries = conversation.messages.flatMap((message) => {
    const content = messageContent(message)
    if (!content) return []
    const role = message.role === 'user' ? '用户' : message.role === 'assistant' ? '助手' : '系统'
    return [{ role, content }]
  })
  if (entries.length === 0) return prompt

  const selected: string[] = []
  let used = 0
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    const entry = entries[index]
    const line = `${entry.role}：${entry.content}`
    const remaining = MAX_HISTORY_CHARS - used - (selected.length > 0 ? 2 : 0)
    if (line.length <= remaining) {
      selected.unshift(line)
      used += line.length + (selected.length > 1 ? 2 : 0)
      continue
    }
    if (remaining > 200) selected.unshift(`[较早历史已省略]\n${entry.role}：${entry.content.slice(-remaining)}`)
    break
  }

  return [
    '请接续下面这段历史对话，并直接回答最后的新消息。不要复述这段说明。',
    '<conversation_history>',
    selected.join('\n\n'),
    '</conversation_history>',
    '<new_user_message>',
    prompt,
    '</new_user_message>',
  ].join('\n')
}

export function sideTaskContinuationPrompt(parent: Conversation, prompt: string): string {
  return [
    '你正在执行一个从父会话分出的侧边任务。请利用下面的父会话上下文完成当前任务，但不要修改父会话本身。',
    codexContinuationPrompt(parent, prompt),
  ].join('\n\n')
}

export function canRestartUnrestorableThread(error: string): boolean {
  return /no restorable canonical state|\bsession not found\b|cannot be resumed: the server reports it does not exist/i.test(error)
}

export function findEmptyConversation(
  conversations: Conversation[],
  workspaceId: string,
  activeConversationId: string | null,
  busyIds: ReadonlySet<string>,
): Conversation | undefined {
  return conversations.find((conversation) => (
    conversation.workspaceId === workspaceId
    && conversation.source !== 'codex'
    && !conversation.scheduledTaskId
    && !conversation.archivedAt
    && conversation.messages.length === 0
    && !conversation.resumeUnavailable
    && !conversation.snapshotReadError
    && !busyIds.has(conversation.id)
    && conversation.id === activeConversationId
  )) || conversations.find((conversation) => (
    conversation.workspaceId === workspaceId
    && conversation.source !== 'codex'
    && !conversation.scheduledTaskId
    && !conversation.archivedAt
    && conversation.messages.length === 0
    && !conversation.resumeUnavailable
    && !conversation.snapshotReadError
    && !busyIds.has(conversation.id)
  ))
}

export function normalizeEmptyConversations(
  conversations: Conversation[],
  settings: DesktopSnapshot['settings'],
  busyIds: ReadonlySet<string>,
): { conversations: Conversation[]; settings: DesktopSnapshot['settings']; removed: number } {
  const workspaceIds = [...new Set(conversations.map((conversation) => conversation.workspaceId))]
  const keepEmptyIds = new Set<string>()
  for (const workspaceId of workspaceIds) {
    const empty = findEmptyConversation(conversations, workspaceId, settings.activeConversationId, busyIds)
    if (empty) keepEmptyIds.add(empty.id)
  }
  const normalized = conversations.filter((conversation) => (
    conversation.messages.length > 0
    || Boolean(conversation.snapshotReadError)
    || Boolean(conversation.scheduledRunId)
    || busyIds.has(conversation.id)
    || keepEmptyIds.has(conversation.id)
  ))
  const activeConversation = normalized.find((conversation) => (
    conversation.id === settings.activeConversationId
    && conversation.workspaceId === settings.activeWorkspaceId
  ))
  return {
    conversations: normalized,
    settings: {
      ...settings,
      activeConversationId: activeConversation?.id || null,
    },
    removed: conversations.length - normalized.length,
  }
}
