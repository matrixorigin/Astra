import { app } from 'electron'
import { access, mkdir, readFile, rename, writeFile } from 'node:fs/promises'
import path from 'node:path'
import type { CodexImportSummary, CollaborationTask, Conversation, DesktopSnapshot, PermissionMode, ScheduledTask, ScheduledTaskRun, WorkRecord, Workspace } from '@shared/types'
import { VISIBLE_PERMISSION_MODES } from '@shared/types'
import { DEFAULT_APPEARANCE, normalizeAppearance } from '@shared/appearance'
import { DEFAULT_NOTIFICATION_PREFERENCES, normalizeNotificationPreferences } from '@shared/notifications'
import { applyWorkspacePolicy, workspaceName } from './workspace-policy'

interface Store {
  workspaces: Workspace[]
  conversations: Conversation[]
  collaborationTasks: CollaborationTask[]
  subagents: Conversation[]
  works: WorkRecord[]
  scheduledTasks: ScheduledTask[]
  scheduledRuns: ScheduledTaskRun[]
  codexImport: CodexImportSummary | null
  fileAccessGuideCompleted: boolean
  settings: DesktopSnapshot['settings']
  restrictWorkspaces: boolean
  deletedConversationIds: string[]
}

async function defaultWorkspace(): Promise<Workspace> {
  const home = app.getPath('home')
  const name = workspaceName(home)
  try {
    await access(home)
    return { id: crypto.randomUUID(), path: home, name, available: true }
  } catch {
    return { id: crypto.randomUUID(), path: home, name, available: false }
  }
}

async function archiveWorkspaces(workspaces: Workspace[], conversations: Conversation[]): Promise<void> {
  if (workspaces.length === 0 && conversations.length === 0) return
  const serialized = `${JSON.stringify({
    archivedAt: new Date().toISOString(),
    workspaces,
    conversations: conversations.map((conversation) => ({ ...conversation, messages: [], snapshotReadError: undefined })),
  }, null, 2)}\n`
  let file = path.join(app.getPath('userData'), 'workspace-archive.json')
  await mkdir(path.dirname(file), { recursive: true })
  try {
    await writeFile(file, serialized, { encoding: 'utf8', flag: 'wx' })
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error
    file = path.join(app.getPath('userData'), `workspace-archive-${Date.now()}.json`)
    await writeFile(file, serialized, { encoding: 'utf8', flag: 'wx' })
  }
}

export class DesktopStore {
  private readonly file = path.join(app.getPath('userData'), 'workspace.json')
  private data: Store | null = null
  private writeQueue: Promise<void> = Promise.resolve()

  async load(): Promise<Store> {
    if (this.data) return this.data
    const serialized = await readFile(this.file, 'utf8').catch((error: NodeJS.ErrnoException) => {
      if (error.code === 'ENOENT') return null
      throw new Error(`无法读取工作区索引 ${this.file}。请检查磁盘和文件权限后重试。`, { cause: error })
    })
    if (serialized !== null) {
      let stored: Partial<Store>
      try {
        stored = JSON.parse(serialized)
      } catch (error) {
        throw new Error(`工作区索引 ${this.file} 已损坏。原文件已保留，请从备份恢复后重试。`, { cause: error })
      }
      if (!stored || !Array.isArray(stored.workspaces) || !Array.isArray(stored.conversations)
        || !stored.settings || typeof stored.settings !== 'object' || Array.isArray(stored.settings)) {
        throw new Error(`工作区索引 ${this.file} 格式无效。原文件已保留，请从备份恢复后重试。`)
      }
      this.data = {
        ...stored,
        workspaces: stored.workspaces,
        conversations: stored.conversations,
        settings: stored.settings,
        codexImport: stored.codexImport ?? null,
        subagents: Array.isArray(stored.subagents) ? stored.subagents : [],
        collaborationTasks: Array.isArray(stored.collaborationTasks) ? stored.collaborationTasks : [],
        works: Array.isArray(stored.works) ? stored.works : [],
        scheduledTasks: Array.isArray(stored.scheduledTasks) ? stored.scheduledTasks : [],
        scheduledRuns: Array.isArray(stored.scheduledRuns) ? stored.scheduledRuns : [],
        fileAccessGuideCompleted: stored.fileAccessGuideCompleted !== false,
        restrictWorkspaces: stored.restrictWorkspaces === true,
        deletedConversationIds: Array.isArray(stored.deletedConversationIds) ? stored.deletedConversationIds : [],
      }
    } else {
      const workspace = await defaultWorkspace()
      this.data = {
        workspaces: [workspace],
        conversations: [],
        collaborationTasks: [],
        subagents: [],
        works: [],
        scheduledTasks: [],
        scheduledRuns: [],
        codexImport: null,
        fileAccessGuideCompleted: false,
        restrictWorkspaces: false,
        deletedConversationIds: [],
        settings: {
          model: 'deepseek-v4.1-flash',
          permissionMode: 'prompt',
          ...DEFAULT_APPEARANCE,
          ...DEFAULT_NOTIFICATION_PREFERENCES,
          activeWorkspaceId: workspace.id,
          activeConversationId: null,
        },
      }
    }
    const permissionMode = this.data.settings.permissionMode as PermissionMode
    if (!(VISIBLE_PERMISSION_MODES as readonly PermissionMode[]).includes(permissionMode)) {
      this.data.settings.permissionMode = permissionMode === 'accept_edits' ? 'auto' : 'prompt'
    }
    Object.assign(this.data.settings, normalizeAppearance(this.data.settings))
    Object.assign(this.data.settings, normalizeNotificationPreferences(this.data.settings))
    let policyChanged = false
    if (this.data.restrictWorkspaces) {
      const policy = applyWorkspacePolicy(this.data)
      if (policy.changed) {
        policyChanged = true
        await archiveWorkspaces(policy.archivedWorkspaces, policy.archivedConversations)
        const remap = <T extends { workspaceId: string }>(item: T): T => {
          const workspaceId = policy.workspaceIdMap.get(item.workspaceId)
          return workspaceId ? { ...item, workspaceId } : item
        }
        const keep = <T extends { workspaceId: string }>(item: T): boolean => (
          policy.workspaces.some((workspace) => workspace.id === item.workspaceId)
          || policy.workspaceIdMap.has(item.workspaceId)
        )
        this.data = {
          workspaces: policy.workspaces,
          conversations: policy.conversations,
          collaborationTasks: this.data.collaborationTasks.filter(keep).map(remap),
          subagents: this.data.subagents.filter(keep).map(remap),
          works: this.data.works.filter(keep).map(remap),
          scheduledTasks: this.data.scheduledTasks.filter(keep).map(remap),
          scheduledRuns: this.data.scheduledRuns.filter(keep).map(remap),
          codexImport: this.data.codexImport,
          fileAccessGuideCompleted: this.data.fileAccessGuideCompleted,
          settings: policy.settings,
          restrictWorkspaces: true,
          deletedConversationIds: this.data.deletedConversationIds,
        }
      }
    }
    for (const conversation of [...this.data.conversations, ...this.data.subagents]) {
      for (const message of conversation.messages) {
        if (message.status === 'streaming') message.status = 'interrupted'
        for (const tool of message.tools) {
          if (tool.status === 'running') tool.status = 'failed'
        }
      }
      for (const checkpoint of conversation.checkpoints || []) {
        if (checkpoint.status !== 'running') continue
        const message = conversation.messages.find((item) => item.id === checkpoint.messageId)
        checkpoint.status = message?.status === 'completed' ? 'completed' : message?.status === 'failed' ? 'failed' : 'interrupted'
        checkpoint.updatedAt = new Date().toISOString()
      }
      if (conversation.subagent?.status === 'running') {
        conversation.subagent.status = 'failed'
        conversation.subagent.error = 'Astra Desktop 已关闭，子智能体状态未完成。'
      }
    }
    if (policyChanged) await this.save()
    return this.data
  }

  getCurrent(): Store {
    if (!this.data) throw new Error('Desktop state has not loaded.')
    return this.data
  }

  async save(): Promise<void> {
    const data = await this.load()
    const persisted = {
      ...data,
      conversations: data.conversations.map((conversation) => ({ ...conversation, messages: [], snapshotReadError: undefined })),
      subagents: data.subagents.map((conversation) => ({ ...conversation, messages: [], snapshotReadError: undefined })),
    }
    const serialized = `${JSON.stringify(persisted, null, 2)}\n`
    const write = this.writeQueue.then(async () => {
      await mkdir(path.dirname(this.file), { recursive: true })
      const temporary = `${this.file}.tmp`
      await writeFile(temporary, serialized, 'utf8')
      await rename(temporary, this.file)
    })
    this.writeQueue = write.catch(() => undefined)
    await write
  }
}
