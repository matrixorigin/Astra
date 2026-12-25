import type { Conversation, Workspace, WorkspaceMetadataPatch } from '@shared/types'
import { WORKSPACE_COLORS, WORKSPACE_SHAPES } from '@shared/types'

export function normalizeWorkspaceName(input: string): string {
  const name = input.trim().replace(/\s+/g, ' ')
  if (!name) throw new Error('请输入工作区名称。')
  if (name.length > 64) throw new Error('工作区名称不能超过 64 个字符。')
  if (!/^[\p{L}\p{N}][\p{L}\p{N} ._-]*$/u.test(name) || name === '.' || name === '..') {
    throw new Error('工作区名称只能包含文字、数字、空格、点、下划线和连字符。')
  }
  return name
}

export function normalizeWorkspaceEmoji(input: string | null | undefined): string | undefined {
  const emoji = input?.trim() || ''
  if (!emoji) return undefined
  const graphemes = [...new Intl.Segmenter('zh-CN', { granularity: 'grapheme' }).segment(emoji)]
  if (graphemes.length !== 1 || !/\p{Extended_Pictographic}/u.test(emoji)) {
    throw new Error('请输入一个表情。')
  }
  return emoji
}

export function applyWorkspaceMetadata(workspace: Workspace, input: WorkspaceMetadataPatch): Workspace {
  const updated = { ...workspace }
  if (input.name !== undefined) {
    updated.name = normalizeWorkspaceName(input.name)
    updated.nameCustomized = true
  }
  if (input.pinned !== undefined) {
    if (typeof input.pinned !== 'boolean') throw new Error('工作区置顶状态无效。')
    updated.pinned = input.pinned
  }
  if (input.instructionsEnabled !== undefined) {
    if (typeof input.instructionsEnabled !== 'boolean') throw new Error('工作区指令状态无效。')
    updated.instructionsEnabled = input.instructionsEnabled
  }
  if (input.emoji !== undefined) {
    const emoji = normalizeWorkspaceEmoji(input.emoji)
    if (emoji) updated.emoji = emoji
    else delete updated.emoji
  }
  if (input.color !== undefined) {
    if (!(WORKSPACE_COLORS as readonly string[]).includes(input.color)) throw new Error('工作区颜色无效。')
    updated.color = input.color
  }
  if (input.shape !== undefined) {
    if (!(WORKSPACE_SHAPES as readonly string[]).includes(input.shape)) throw new Error('工作区形状无效。')
    updated.shape = input.shape
  }
  return updated
}

export function orderWorkspaces(workspaces: Workspace[]): Workspace[] {
  return workspaces
    .map((workspace, index) => ({ workspace, index }))
    .sort((a, b) => Number(Boolean(b.workspace.pinned)) - Number(Boolean(a.workspace.pinned)) || a.index - b.index)
    .map(({ workspace }) => workspace)
}

export function activeWorkspaceConversationIds(conversations: Conversation[], workspaceId: string): string[] {
  return conversations
    .filter((conversation) => conversation.workspaceId === workspaceId && !conversation.archivedAt)
    .map((conversation) => conversation.id)
}
