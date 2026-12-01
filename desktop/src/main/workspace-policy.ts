import path from 'node:path'
import type { Conversation, DesktopSnapshot, Workspace } from '@shared/types'
import { orderWorkspaces } from './workspace-metadata'

export const DESKTOP_WORKSPACES = [
  { name: 'matirxflow', directory: 'matirxflow' },
  { name: 'cocos dashboard', directory: 'cocos dashboard' },
  { name: 'sci', directory: 'sci' },
  { name: 'myyyywork', directory: 'mywork' },
  { name: 'autotest', directory: 'autotest' },
  { name: 'OpenMausBot test', directory: 'OpenMausBot test' },
  { name: 'A to A', directory: 'A to A' },
] as const

interface WorkspaceState {
  workspaces: Workspace[]
  conversations: Conversation[]
  settings: DesktopSnapshot['settings']
}

export interface WorkspacePolicyResult extends WorkspaceState {
  changed: boolean
  archivedWorkspaces: Workspace[]
  archivedConversations: Conversation[]
  workspaceIdMap: Map<string, string>
}

function preferredWorkspaceDefinition(workspacePath: string) {
  const directory = path.basename(path.resolve(workspacePath))
  return DESKTOP_WORKSPACES.find((item) => item.directory === directory)
}

export function workspaceDefinition(workspacePath: string) {
  const resolved = path.resolve(workspacePath)
  const preferred = preferredWorkspaceDefinition(resolved)
  if (preferred) return preferred
  const name = path.basename(resolved) || resolved
  return { name, directory: name }
}

export function isAllowedWorkspacePath(workspacePath: string): boolean {
  const resolved = path.resolve(workspacePath)
  return resolved !== path.parse(resolved).root
}

function definitionForWorkspace(workspace: Workspace) {
  return DESKTOP_WORKSPACES.find((item) => item.name === workspace.name || item.directory === path.basename(workspace.path))
}

function workspaceSource(workspace: Workspace): string {
  const resolved = path.resolve(workspace.codexSourcePath || workspace.path)
  return process.platform === 'darwin' && resolved.startsWith('/private/') ? resolved.slice('/private'.length) : resolved
}

function definitionIndex(workspace: Workspace): number {
  const definition = preferredWorkspaceDefinition(workspaceSource(workspace)) || definitionForWorkspace(workspace)
  return definition ? DESKTOP_WORKSPACES.indexOf(definition) : DESKTOP_WORKSPACES.length
}

export function selectDesktopWorkspaces(workspaces: Workspace[], conversations: Conversation[] = []): Workspace[] {
  const activeCounts = new Map<string, number>()
  for (const conversation of conversations) {
    if (conversation.archivedAt) continue
    activeCounts.set(conversation.workspaceId, (activeCounts.get(conversation.workspaceId) || 0) + 1)
  }
  const groups = new Map<string, Workspace[]>()
  for (const workspace of workspaces) {
    if (workspace.managed && workspace.codexSourcePath && !isAllowedWorkspacePath(workspace.codexSourcePath)) continue
    const source = workspaceSource(workspace)
    const group = groups.get(source) || []
    group.push(workspace)
    groups.set(source, group)
  }

  const preferred: Array<{ workspace: Workspace; index: number }> = []
  for (const [source, group] of groups) {
    const definition = workspaceDefinition(source)
    const managed = group
      .filter((workspace) => workspace.managed && ((activeCounts.get(workspace.id) || 0) > 0 || !workspace.codexSourcePath || workspace.retainEmpty))
      .sort((a, b) => Number(b.available !== false) - Number(a.available !== false)
        || (activeCounts.get(b.id) || 0) - (activeCounts.get(a.id) || 0))
    const native = group.filter((workspace) => !workspace.managed)
    const canonical = managed[0] || native[0]
    if (!canonical) continue
    const workspace = !canonical.nameCustomized && canonical.name !== definition.name
      ? { ...canonical, name: definition.name }
      : canonical
    preferred.push({ workspace, index: definitionIndex(canonical) })
  }

  return orderWorkspaces(preferred.sort((a, b) => a.index - b.index).map((entry) => entry.workspace))
}

export function applyWorkspacePolicy(data: WorkspaceState): WorkspacePolicyResult {
  const workspaces = selectDesktopWorkspaces(data.workspaces, data.conversations)
  const workspaceIds = new Set(workspaces.map((workspace) => workspace.id))
  const canonicalBySource = new Map(workspaces.map((workspace) => [workspaceSource(workspace), workspace]))
  const workspaceIdMap = new Map<string, string>()
  for (const workspace of data.workspaces) {
    if (workspaceIds.has(workspace.id)) continue
    const canonical = canonicalBySource.get(workspaceSource(workspace))
    if (canonical) workspaceIdMap.set(workspace.id, canonical.id)
  }
  const conversations = data.conversations.flatMap((conversation) => {
    const mapped = workspaceIdMap.get(conversation.workspaceId)
    if (mapped) return [{ ...conversation, workspaceId: mapped }]
    return workspaceIds.has(conversation.workspaceId) ? [conversation] : []
  })
  const mappedActiveWorkspaceId = workspaceIdMap.get(data.settings.activeWorkspaceId) || data.settings.activeWorkspaceId
  const activeWorkspaceId = workspaceIds.has(mappedActiveWorkspaceId)
    ? mappedActiveWorkspaceId
    : workspaces[0]?.id || ''
  const activeConversation = conversations.find((conversation) => conversation.id === data.settings.activeConversationId && conversation.workspaceId === activeWorkspaceId)
  const settings = {
    ...data.settings,
    activeWorkspaceId,
    activeConversationId: activeConversation?.id || null,
  }
  const changed = workspaces.length !== data.workspaces.length
    || workspaces.some((workspace, index) => workspace.id !== data.workspaces[index]?.id || workspace.name !== data.workspaces[index]?.name)
    || conversations.length !== data.conversations.length
    || conversations.some((conversation, index) => conversation.workspaceId !== data.conversations[index]?.workspaceId)
    || settings.activeWorkspaceId !== data.settings.activeWorkspaceId
    || settings.activeConversationId !== data.settings.activeConversationId

  return {
    workspaces,
    conversations,
    settings,
    changed,
    workspaceIdMap,
    archivedWorkspaces: changed ? data.workspaces.filter((workspace) => !workspaceIds.has(workspace.id) && !workspaceIdMap.has(workspace.id)) : [],
    archivedConversations: changed ? data.conversations.filter((conversation) => !workspaceIds.has(conversation.workspaceId) && !workspaceIdMap.has(conversation.workspaceId)) : [],
  }
}
