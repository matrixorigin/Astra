import type { Conversation } from '@shared/types'

export interface ConversationGroup {
  key: string
  label: string
  items: Conversation[]
}

function dateGroup(value: string): string {
  const date = new Date(value)
  const today = new Date()
  const startOfToday = new Date(today.getFullYear(), today.getMonth(), today.getDate())
  const startOfDate = new Date(date.getFullYear(), date.getMonth(), date.getDate())
  const days = Math.round((startOfToday.getTime() - startOfDate.getTime()) / 86_400_000)
  if (days <= 0) return 'today'
  if (days === 1) return 'yesterday'
  if (days < 7) return 'week'
  return 'older'
}

function sorted(items: Conversation[]): Conversation[] {
  return items.slice().sort((a, b) => new Date(b.updatedAt).getTime() - new Date(a.updatedAt).getTime())
}

export function buildConversationGroups(
  conversations: Conversation[],
  workspaceId: string | undefined,
  query: string,
  archived: boolean,
  searchIds?: Set<string> | null,
): ConversationGroup[] {
  const search = query.trim().toLocaleLowerCase()
  const matches = (conversation: Conversation) => !search || (searchIds
    ? searchIds.has(conversation.id)
    : conversation.title.toLocaleLowerCase().includes(search)
      || conversation.messages.some((message) => message.text.toLocaleLowerCase().includes(search)))
  if (archived) {
    const items = sorted(conversations.filter((conversation) => (
      conversation.workspaceId === workspaceId && Boolean(conversation.archivedAt) && matches(conversation)
    )))
    return [{ key: 'archived', label: '已归档', items }]
  }

  if (search) {
    const items = sorted(conversations.filter((conversation) => !conversation.archivedAt && matches(conversation)))
    return [{ key: 'results', label: `跨工作区搜索 · ${items.length}`, items }]
  }

  const globalPins = sorted(conversations.filter((conversation) => (
    conversation.pinnedGlobal && !conversation.archivedAt && matches(conversation)
  )))
  const workspaceItems = conversations.filter((conversation) => (
    conversation.workspaceId === workspaceId && !conversation.archivedAt && !conversation.pinnedGlobal && matches(conversation)
  ))
  const groups: ConversationGroup[] = []
  if (globalPins.length > 0) groups.push({ key: 'global-pins', label: '全局置顶', items: globalPins })
  const workspacePins = sorted(workspaceItems.filter((conversation) => conversation.pinnedWorkspace))
  if (workspacePins.length > 0) groups.push({ key: 'workspace-pins', label: '工作区置顶', items: workspacePins })
  const remaining = workspaceItems.filter((conversation) => !conversation.pinnedWorkspace)
  const sideTasks = sorted(remaining.filter((conversation) => conversation.sideTask && !conversation.groupName))
  if (sideTasks.length > 0) groups.push({ key: 'side-tasks', label: '侧边任务', items: sideTasks })
  const customNames = [...new Set(remaining.filter((conversation) => conversation.groupName).map((conversation) => conversation.groupName!))]
    .sort((a, b) => a.localeCompare(b, 'zh-CN'))
  for (const name of customNames) {
    groups.push({ key: `group:${name}`, label: name, items: sorted(remaining.filter((conversation) => conversation.groupName === name)) })
  }
  const dated = remaining.filter((conversation) => !conversation.groupName && !conversation.sideTask)
  for (const [key, label] of [
    ['today', '今天'],
    ['yesterday', '昨天'],
    ['week', '过去 7 天'],
    ['older', '更早'],
  ] as const) {
    const items = sorted(dated.filter((conversation) => dateGroup(conversation.updatedAt) === key))
    if (items.length > 0) groups.push({ key, label, items })
  }
  return groups
}

export function buildWorkspaceConversationItems(
  conversations: Conversation[],
  workspaceId: string,
): Conversation[] {
  const workspaceConversations = conversations.filter((conversation) => conversation.workspaceId === workspaceId)
  return buildConversationGroups(workspaceConversations, workspaceId, '', false)
    .flatMap((group) => group.items)
}

export function buildRecentConversationItems(conversations: Conversation[], limit = 10): Conversation[] {
  return sorted(conversations.filter((conversation) => !conversation.archivedAt)).slice(0, limit)
}
