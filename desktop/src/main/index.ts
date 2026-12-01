import { app, BrowserWindow, clipboard, dialog, ipcMain, powerMonitor, protocol, shell } from 'electron'
import electronUpdater from 'electron-updater'
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { constants } from 'node:fs'
import { access, mkdir, readFile, stat, unlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { AstraProcess, turnParams } from './astra-process'
import { AppCloseGuard } from './app-close-guard'
import { describeTurnError, delay, isIntentionalInterruption, withActiveRunRetry } from './turn-recovery'
import { pauseRunningTurns } from './turn-shutdown'
import { readAuth, readModels, refreshCredentials, runCli, startThreadWithAuthRecovery } from './cli'
import { DesktopStore } from './store'
import { findAstraJournal, isAstraJournalPath, listAstraJournals, readAstraJournal, resolveAstraJournalSelection } from './journal'
import { codexImportRoot, detectCodexResources, importCodexSnapshot, isCodexImportConversationPath, migrateCodexWorkspacePaths, readCodexConversationSnapshot, recoverCodexImportMetadata, resetCodexImportFiles } from './codex-import'
import { ensureImportedResourcesActivated, resetImportedCodexResources } from './imported-resources'
import { canUseImportedWorkspace, isCodexWorkspace } from './codex-workspace'
import { isAstraConversationPath, readAstraConversationSnapshot, saveAstraConversationSnapshot } from './astra-conversations'
import { canRestartUnrestorableThread, codexContinuationPrompt, findEmptyConversation, normalizeEmptyConversations, sideTaskContinuationPrompt } from './conversation-context'
import { BrowserManager } from './browser'
import { snapshotConversations } from './conversation-snapshot'
import { AutomationBridge } from './automation-bridge'
import { automationInstructions } from './automation-instructions'
import { automationRoot, automationWrapperPath } from './automation-paths'
import { AutomationService } from './automation-service'
import { DesktopAutomationDriver } from './desktop-driver'
import { readDocumentPreview, resolveDocumentFile } from './document-preview'
import { copyWorkspaceDocument, documentOpenCommand, readWorkspaceDocumentContent } from './document-actions'
import { readWorkspaceInstructions, saveWorkspaceInstructions } from './workspace-instructions'
import { applyModelContextChange, mergeRuntimeContext, parseRuntimeFeedbackContext, parseSavedContinuation, seedConversationContext } from './runtime-context'
import {
  applyConversationResend,
  branchTitle,
  conversationExportFileName,
  conversationToJson,
  conversationToMarkdown,
  planConversationBranch,
  planConversationCheckpoint,
  type BranchAction,
  type ConversationExportFormat,
} from './conversation-actions'
import { configureMcpCredential as configureMcpCredentialConfig, configureWechatMcp, getExternalCapabilities, removeMcpServer, saveMcpServer as saveMcpServerConfig, setMcpServerEnabled as setMcpServerEnabledConfig, testMcpServer } from './mcp'
import { authorizeMcpOAuth } from './mcp-oauth'
import { CapabilityEventStore } from './capability-events'
import { readCapabilityCenter } from './capability-center'
import { completeMessageStep, completeRunningSteps, completeToolStep, startMessageStep, startToolStep, updateThinkingStep } from './run-steps'
import { applySubagentInspection, applySubagentStatusToParentStep, isSubagentControlAction, linkSubagentStep, messagesForRun, parseAstraSessionInspection } from './subagents'
import { attachmentRoot, isAttachmentPath, registerAttachmentProtocol, saveFileAttachments } from './attachments'
import { withFilePrompt } from './file-policy'
import { fileAccessSnapshot, inspectDocumentsAccess, openFilesAndFoldersSettings } from './file-access'
import { applyWorkspacePolicy, DESKTOP_WORKSPACES, isAllowedWorkspacePath, workspaceDefinition } from './workspace-policy'
import { activeWorkspaceConversationIds, applyWorkspaceMetadata, normalizeWorkspaceName, orderWorkspaces } from './workspace-metadata'
import { WorkspaceMemoryStore } from './workspace-memory'
import { buildWorkspaceBriefing, conversationReference, readProjectKnowledge, shouldSeedWorkspaceContext, workspaceContinuationPrompt } from './workspace-briefing'
import { collaborationContinuationPrompt, collaborationInstructionPrompt, collaborationInstructions, conversationListItem, conversationReadout, ConversationCollaborationServer, ensureCollaborationCli, referencedConversationsPrompt, validateCollaborationDispatch, type CollaborationRequest } from './conversation-collaboration'
import { interruptRecoveredConversationRuntime, planCollaborationRecovery } from './collaboration-recovery'
import { buildInfo } from './build-info'
import { DesktopNotificationCenter } from './notification-center'
import { captureWorkspaceTree, createWorkspaceChangeSet, readWorkspaceChangeSetPatch, undoWorkspaceChangeSet, type WorkspaceTreeSnapshot } from './change-set'
import { appendConversationCheckpoint, checkpointContinuationPrompt, checkpointHistory, isLatestConversationCheckpoint, readTaskCheckpointMessage, removeTaskCheckpointData, restoreWorkspaceCheckpoint, retainTaskCheckpointTrees, saveTaskCheckpointMessage } from './task-checkpoints'
import { launchAstraWorkContinue, launchAstraWorkStart, showAstraWork } from './work'
import { markQuietTurns, resolveTurnExecutionContext, scheduledTaskExecution, TurnNotifications, type TurnExecutionContext } from './turn-execution'
import { ScheduledTaskService } from './scheduled-task-service'
import { VoiceInputService, openVoicePrivacySettings } from './speech-recognition'
import { normalizeUpdateFeedUrl, UpdateService } from './update-service'
import { isThemeMode, isThemePreset } from '@shared/appearance'
import type {
  Approval,
  AstraEvent,
  AstraHistoryItem,
  AuthInfo,
  AutomationState,
  CollaborationTask,
  CollaborationServiceStatus,
  ChatMessage,
  CodexImportOptions,
  CodexImportProgress,
  CodexImportResult,
  CapabilityCenterSnapshot,
  Conversation,
  ConversationMetadataPatch,
  DesktopApi,
  DesktopSnapshot,
  MessageStreamDelta,
  DocumentsAccessStatus,
  FileAttachment,
  FileAttachmentInput,
  FileAccessSnapshot,
  ModelInfo,
  NotificationTarget,
  ScheduledTask,
  ScheduledTaskRun,
  ScheduledTaskRunStatus,
  TaskCheckpoint,
  ToolCall,
  WorkContinueInput,
  WorkRecord,
  WorkStartInput,
  Workspace,
  WorkspaceChangeSet,
} from '@shared/types'

const { autoUpdater } = electronUpdater

protocol.registerSchemesAsPrivileged([{
  scheme: 'astra-attachment',
  privileges: { standard: true, secure: true, supportFetchAPI: true, corsEnabled: true },
}])

const store = new DesktopStore()
let memoryStore: WorkspaceMemoryStore | null = null
let capabilityEvents: CapabilityEventStore | null = null
let collaborationServer: ConversationCollaborationServer | null = null
let collaborationSocket = ''
let collaborationCli = ''
let collaborationServerStart: Promise<void> | null = null
let collaborationServiceStatus: CollaborationServiceStatus = {
  state: 'starting',
  detail: '协作服务正在启动。',
  updatedAt: new Date().toISOString(),
}
const singleInstanceLock = app.requestSingleInstanceLock()
let window: BrowserWindow | null = null
let browserManager: BrowserManager | null = null
let desktopDriver: DesktopAutomationDriver | null = null
let automationService: AutomationService | null = null
let automationBridge: AutomationBridge | null = null
let voiceInputService: VoiceInputService | null = null
let updateService: UpdateService | null = null
let scheduledTaskService: ScheduledTaskService | null = null
const scheduledRunWaiters = new Map<string, () => void>()
let executable = ''
let version = ''
let auth: AuthInfo = { signedIn: false, summary: 'Checking Astra…' }
let models: ModelInfo[] = []
let documentsAccessStatus: DocumentsAccessStatus = 'unknown'
interface ActiveTurn {
  conversationId: string
  workspaceId: string
  threadId: string
  turnId: string
  process: AstraProcess
  lastActivityAt: number
  quiet: boolean
  runId?: string
  collaborationTaskId?: string
  changeBaseline?: WorkspaceTreeSnapshot
  checkpointId?: string
  scheduledTaskId?: string
  scheduledRunId?: string
}
const activeTurns = new Map<string, ActiveTurn>()
let snapshotRevision = 0
const workOperations = new Set<string>()
const workProcesses = new Map<string, ChildProcessWithoutNullStreams>()
const startingTurnBaselines = new Map<string, WorkspaceTreeSnapshot>()
const interruptedTurns = new Set<string>()
const startingTurns = new Set<string>()
const queuedTurnDrains = new Set<string>()
const workspaceRestoreLocks = new Map<string, string>()
const oauthFlows = new Map<string, AbortController>()
const TURN_STALL_TIMEOUT_MS = Number(process.env.ASTRA_DESKTOP_TURN_STALL_MS) || 5 * 60_000
const TURN_STALL_CHECK_MS = 15_000
const conversationCreations = new Map<string, Promise<Conversation>>()
const liveProcesses = new Set<AstraProcess>()
const collaborationSessions = new Map<string, { token: string; process: AstraProcess }>()
const pendingCollaborationDispatches = new Map<string, Promise<CollaborationTask>>()
const automationProcesses = new Map<string, AstraProcess>()
const approvals = new Map<string, { approval: Approval; process: AstraProcess }>()
const hydratedCodexConversations = new Set<string>()
const hydratedAstraConversations = new Set<string>()
const subagentPollers = new Map<string, NodeJS.Timeout>()
const subagentSyncs = new Map<string, Promise<void>>()
const SUBAGENT_POLL_MS = 1_200
const turnSettlements = new Set<Promise<void>>()
let pausingForQuit = false
let codexRecoveryAttempted = false
const closeGuard = new AppCloseGuard({
  runningTaskCount,
  confirm: confirmCloseWithRunningTasks,
  pauseTasks: pauseTasksForQuit,
  quit: () => app.quit(),
  reportPauseError: (error) => {
    dialog.showErrorBox('无法暂停并退出', `${errorText(error)}\n\nAstra Desktop 将保持打开，请稍后重试。`)
  },
})

const notificationCenter = new DesktopNotificationCenter({
  onNavigate: revealNotification,
  onChange: () => void broadcast(),
  onActivate: () => void activateMainWindow(),
  onToggleDoNotDisturb: toggleNotificationDoNotDisturb,
})

function capabilityEventStore(): CapabilityEventStore {
  capabilityEvents ??= new CapabilityEventStore(path.join(app.getPath('userData'), 'capability-events.json'))
  return capabilityEvents
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function workspaceMemories(): WorkspaceMemoryStore {
  memoryStore ||= new WorkspaceMemoryStore(path.join(app.getPath('userData'), 'workspace-context.sqlite'))
  return memoryStore
}

function currentAutomationState(): AutomationState {
  return desktopDriver?.getState() || { mode: 'idle', activeApp: '', lastAction: '', error: '' }
}

function currentFileAccess(guideCompleted: boolean): FileAccessSnapshot {
  return fileAccessSnapshot(process.platform, documentsAccessStatus, guideCompleted)
}

async function requestDocumentsAccess(): Promise<FileAccessSnapshot> {
  const data = await store.load()
  if (process.platform === 'darwin') {
    documentsAccessStatus = await inspectDocumentsAccess(app.getPath('documents'))
  }
  if (documentsAccessStatus === 'granted' && !data.fileAccessGuideCompleted) {
    data.fileAccessGuideCompleted = true
    await store.save()
  }
  const result = currentFileAccess(data.fileAccessGuideCompleted)
  await broadcast()
  return result
}

async function dismissFileAccessGuide(): Promise<FileAccessSnapshot> {
  const data = await store.load()
  if (!data.fileAccessGuideCompleted) {
    data.fileAccessGuideCompleted = true
    await store.save()
  }
  const result = currentFileAccess(data.fileAccessGuideCompleted)
  await broadcast()
  return result
}

function requireDesktopDriver(): DesktopAutomationDriver {
  if (!desktopDriver) throw new Error('桌面自动化尚未就绪。')
  return desktopDriver
}

function activeWorkspace(): Workspace {
  const data = store.getCurrent()
  return data.workspaces.find((item) => item.id === data.settings.activeWorkspaceId) || data.workspaces[0]
}

function workspaceForConversation(conversation: Conversation): Workspace {
  const data = store.getCurrent()
  const workspace = data.workspaces.find((item) => item.id === conversation.workspaceId)
  if (!workspace) throw new Error('Project not found.')
  return workspace
}

function activeConversation(): Conversation | null {
  const data = store.getCurrent()
  const id = data.settings.activeConversationId
  return data.conversations.find((item) => item.id === id) || null
}

async function hydrateConversations(): Promise<void> {
  const data = await store.load()
  for (const conversation of [...data.conversations, ...data.subagents]) {
    if (activeTurns.has(conversation.id) || startingTurns.has(conversation.id)) continue
    if (conversation.source === 'codex') {
      if (hydratedCodexConversations.has(conversation.id)) continue
      const astraSnapshot = conversation.astraSnapshotPath
        ? await readAstraConversationSnapshot(conversation.astraSnapshotPath)
        : null
      if (astraSnapshot) {
        conversation.messages = astraSnapshot.messages
        conversation.title = conversation.titleOverride || astraSnapshot.title
        conversation.model = astraSnapshot.model
        conversation.createdAt = astraSnapshot.createdAt
        conversation.updatedAt = astraSnapshot.updatedAt
        hydratedCodexConversations.add(conversation.id)
        continue
      }
      if (!conversation.sourcePath) continue
      const snapshot = await readCodexConversationSnapshot(conversation.sourcePath)
      if (!snapshot) continue
      conversation.messages = snapshot.messages
      conversation.title = conversation.titleOverride || snapshot.title
      conversation.model = snapshot.model
      conversation.createdAt = snapshot.createdAt
      conversation.updatedAt = snapshot.updatedAt
      hydratedCodexConversations.add(conversation.id)
      continue
    }
    if (hydratedAstraConversations.has(conversation.id)) continue
    let snapshotPath = conversation.sourcePath || ''
    let snapshot = snapshotPath ? await readAstraConversationSnapshot(snapshotPath) : null
    if (!snapshot) {
      const journalPath = conversation.sourcePath && isAstraJournalPath(conversation.sourcePath)
        ? conversation.sourcePath
        : await findAstraJournal(conversation.id)
      const journal = journalPath ? await readAstraJournal(journalPath) : null
      snapshot = journal
        ? {
            version: 1 as const,
            source: 'astra' as const,
            id: journal.id,
            title: journal.title,
            model: journal.model,
            createdAt: journal.createdAt,
            updatedAt: journal.updatedAt,
            messages: journal.messages,
          }
        : {
            version: 1 as const,
            source: 'astra' as const,
            id: conversation.id,
            title: conversation.title,
            model: conversation.model,
            createdAt: conversation.createdAt,
            updatedAt: conversation.updatedAt,
            messages: conversation.messages,
          }
      snapshotPath = await saveAstraConversationSnapshot({ ...conversation, ...snapshot })
    }
    if (!snapshot || snapshot.messages.length < conversation.messages.length) continue
    conversation.sourcePath = snapshotPath
    conversation.messages = snapshot.messages
    conversation.model = snapshot.model
    conversation.createdAt = snapshot.createdAt
    conversation.updatedAt = snapshot.updatedAt
    if (!conversation.title || conversation.title === 'New conversation') conversation.title = snapshot.title
    if (conversation.titleOverride) conversation.title = conversation.titleOverride
    hydratedAstraConversations.add(conversation.id)
  }
}

async function snapshot(): Promise<DesktopSnapshot> {
  const data = await store.load()
  if (!codexRecoveryAttempted) {
    codexRecoveryAttempted = true
    const recovered = await recoverCodexImportMetadata(data)
    const migrated = await migrateCodexWorkspacePaths(data)
    if (recovered || migrated) await store.save()
  }
  await hydrateConversations()
  const busyIds = new Set([...activeTurns.keys(), ...startingTurns.keys()])
  const normalized = normalizeEmptyConversations(data.conversations, data.settings, busyIds)
  if (normalized.removed > 0) {
    data.conversations = normalized.conversations
    data.settings = normalized.settings
    if (data.codexImport) {
      const codexCount = data.conversations.filter((conversation) => conversation.source === 'codex').length
      data.codexImport = { ...data.codexImport, conversations: codexCount }
    }
    await store.save()
  }
  const recoveredWorks = data.works.some((work) => work.activity === 'working' && !workProcesses.has(work.id))
  if (recoveredWorks) {
    data.works = data.works.map((work) => work.activity === 'working' && !workProcesses.has(work.id)
      ? { ...work, activity: 'idle', status: work.status === 'running' ? 'blocked' : work.status, updatedAt: new Date().toISOString() }
      : work)
    await store.save()
  }
  return {
    auth,
    collaborationTasks: data.collaborationTasks,
    build: { commit: buildInfo.commit, time: buildInfo.time, appVersion: app.getVersion() },
    astraVersion: version,
    astraPath: executable,
    models,
    workspaces: orderWorkspaces(data.workspaces),
    conversations: snapshotConversations(data.conversations, data.settings.activeConversationId),
    subagents: snapshotConversations(data.subagents, data.settings.activeConversationId, (conversation) => conversation.parentId === data.settings.activeConversationId),
    works: data.works,
    scheduledTasks: data.scheduledTasks || [],
    scheduledRuns: data.scheduledRuns || [],
    voice: voiceInputService?.snapshot() || { status: 'idle', locale: 'zh-CN', elapsedMs: 0 },
    update: updateService?.snapshot(),
    runningConversationIds: [...new Set([...activeTurns.keys(), ...startingTurns.keys()])],
    quietConversationIds: [...activeTurns.values()].filter((turn) => turn.quiet).map((turn) => turn.conversationId),
    revision: ++snapshotRevision,
    approvals: [...approvals.values()].map(({ approval }) => approval),
    notifications: notificationCenter.snapshot(),
    automation: currentAutomationState(),
    codexImport: data.codexImport || null,
    fileAccess: currentFileAccess(data.fileAccessGuideCompleted),
    settings: data.settings,
  }
}

async function broadcast(): Promise<void> {
  if (!window || window.isDestroyed()) return
  window.webContents.send('astra:snapshot', await snapshot())
}

function emitEvent(conversationId: string, method: string, params: Record<string, unknown>, messageDelta?: MessageStreamDelta): void {
  if (!window || window.isDestroyed()) return
  const event: AstraEvent = { conversationId, method, params }
  if (messageDelta) event.messageDelta = { ...messageDelta, revision: ++snapshotRevision }
  window.webContents.send('astra:event', event)
}

function setRunning(): void {
  window?.webContents.send('astra:running', [...new Set([...activeTurns.keys(), ...startingTurns.keys()])])
}

function runningTaskCount(): number {
  return new Set([...activeTurns.keys(), ...startingTurns.keys()]).size
}

function trackTurnSettlement(settlement: Promise<void>): void {
  turnSettlements.add(settlement)
  void settlement.then(
    () => turnSettlements.delete(settlement),
    () => turnSettlements.delete(settlement),
  )
}

async function confirmCloseWithRunningTasks(taskCount: number): Promise<boolean> {
  const options: Electron.MessageBoxOptions = {
    type: 'warning',
    title: '暂停任务并退出？',
    message: `还有 ${taskCount} 个任务正在执行。`,
    detail: '退出前会自动暂停任务并保存当前对话，下次打开 Astra Desktop 后可继续。',
    buttons: ['取消', '暂停并退出'],
    defaultId: 0,
    cancelId: 0,
    noLink: true,
  }
  const result = window && !window.isDestroyed()
    ? await dialog.showMessageBox(window, options)
    : await dialog.showMessageBox(options)
  return result.response === 1
}

async function findExecutable(): Promise<string> {
  const home = os.homedir()
  const candidates = [
    process.env.ASTRA_DESKTOP_BIN,
    ...(process.env.PATH || '').split(path.delimiter).filter(Boolean).map((directory) => path.join(directory, 'astra')),
    path.join(home, '.local/bin/astra'),
    path.join(home, '.local/share/moi/client/bin/astra'),
    '/usr/local/bin/astra',
    '/opt/homebrew/bin/astra',
  ].filter((value): value is string => Boolean(value))
  for (const candidate of new Set(candidates)) {
    try {
      await access(candidate, constants.X_OK)
      return candidate
    } catch {
      continue
    }
  }
  throw new Error('Astra CLI not found. Install Astra or set ASTRA_DESKTOP_BIN.')
}

async function stopProcessInstance(current: AstraProcess): Promise<void> {
  liveProcesses.delete(current)
  for (const [conversationId, session] of collaborationSessions) {
    if (session.process === current) collaborationSessions.delete(conversationId)
  }
  for (const [conversationId, process] of automationProcesses) {
    if (process === current) {
      automationProcesses.delete(conversationId)
      desktopDriver?.releaseConversation(conversationId)
    }
  }
  await current.stop()
}

async function startProcess(workspace: Workspace, conversationId = '', execution?: TurnExecutionContext): Promise<AstraProcess> {
  if (isCodexWorkspace(workspace) && !canUseImportedWorkspace(workspace)) {
    throw new Error('Codex 会话的工作目录不可用。可重新选择该工作区导入。')
  }
  if (workspace.available === false || (workspace.codexWorkspaceMode === 'local'
    && !await stat(workspace.path).then((entry) => entry.isDirectory(), () => false))) {
    throw new Error(`项目目录不存在：${workspace.path}`)
  }
  const data = await store.load()
  const scheduled = Boolean(execution?.scheduledRunId)
  const model = execution?.model || data.settings.model
  const collaborationToken = !scheduled && conversationId && collaborationServer ? crypto.randomUUID() : ''
  const extraDirectories = scheduled ? [] : [attachmentRoot(), automationRoot()]
  await Promise.all(extraDirectories.map((directory) => mkdir(directory, { recursive: true })))
  const binDirectory = path.dirname(automationWrapperPath())
  const current = new AstraProcess(executable, workspace.path, model, undefined, extraDirectories, {
    instructionsEnabled: workspace.instructionsEnabled !== false,
    environment: !scheduled && conversationId ? {
      ASTRA_DESKTOP_CONVERSATION_ID: conversationId,
      ASTRA_DESKTOP_COLLABORATION_SOCKET: collaborationSocket,
      ASTRA_DESKTOP_COLLABORATION_CLI: collaborationCli,
      ASTRA_DESKTOP_COLLABORATION_TOKEN: collaborationToken,
    } : {},
  }, scheduled ? {} : {
    PATH: [binDirectory, process.env.PATH || ''].filter(Boolean).join(path.delimiter),
    ASTRA_DESKTOP_AUTOMATION_CONVERSATION: conversationId,
    ASTRA_DESKTOP_AUTOMATION_TOKEN: automationBridge?.tokenFor(conversationId) || '',
  })
  try {
    await current.start()
    liveProcesses.add(current)
    if (collaborationToken) collaborationSessions.set(conversationId, { token: collaborationToken, process: current })
    if (!scheduled && conversationId) automationProcesses.set(conversationId, current)
    return current
  } catch (error) {
    await stopProcessInstance(current)
    throw error
  }
}

async function startNativeThreadId(workspace: Workspace, execution?: TurnExecutionContext): Promise<string> {
  const current = await startProcess(workspace, '', execution)
  try {
    const result = await startThread(current, workspace)
    const id = (result.thread as { id?: string })?.id || ''
    if (!id) throw new Error('Astra did not return a session ID.')
    return id
  } finally {
    await stopProcessInstance(current)
  }
}

async function startThread(current: AstraProcess, workspace: Workspace): Promise<Record<string, unknown>> {
  return startThreadWithAuthRecovery(current, async () => {
    try {
      await refreshCredentials(executable, workspace.path)
    } finally {
      auth = await readAuth(executable)
      await broadcast()
    }
  })
}

const TERMINAL_SCHEDULED_STATUSES = new Set<ScheduledTaskRunStatus>([
  'completed',
  'failed',
  'interrupted',
  'skipped',
])

async function assertScheduledRunActive(runId: string): Promise<void> {
  const run = store.getCurrent().scheduledRuns.find((item) => item.id === runId)
  if (!run || TERMINAL_SCHEDULED_STATUSES.has(run.status)) throw new Error('定时任务运行已取消或结束。')
}

function waitForScheduledRun(runId: string): Promise<void> {
  const run = store.getCurrent().scheduledRuns.find((item) => item.id === runId)
  if (!run || TERMINAL_SCHEDULED_STATUSES.has(run.status)) return Promise.resolve()
  return new Promise((resolve) => scheduledRunWaiters.set(runId, resolve))
}

async function launchScheduledTask(task: ScheduledTask, run: ScheduledTaskRun): Promise<void> {
  const data = await store.load()
  const workspace = data.workspaces.find((item) => item.id === task.workspaceId)
  if (!workspace) throw new Error('定时任务工作区不存在。')
  if (workspace.available === false) throw new Error(`项目目录不存在：${workspace.path}`)
  const execution = scheduledTaskExecution(task, run.id)
  const threadId = await startNativeThreadId(workspace, execution)
  await assertScheduledRunActive(run.id)
  const now = new Date().toISOString()
  const conversation: Conversation = {
    id: threadId,
    workspaceId: workspace.id,
    title: `定时 · ${task.name}`,
    model: task.model,
    messages: [],
    createdAt: now,
    updatedAt: now,
    source: 'astra',
    resumeUnavailable: false,
    scheduledTaskId: task.id,
    scheduledRunId: run.id,
  }
  data.conversations.unshift(conversation)
  const persistedRun = data.scheduledRuns.find((item) => item.id === run.id)
  if (persistedRun) persistedRun.conversationId = conversation.id
  await persistConversationSnapshot(conversation)
  await store.save()
  const completion = waitForScheduledRun(run.id)
  try {
    await startTurn(conversation, task.prompt, [], undefined, false, false, execution)
    await completion
  } finally {
    scheduledRunWaiters.delete(run.id)
  }
}

function scheduledWorkspaceBusy(workspaceId: string): boolean {
  const data = store.getCurrent()
  const workspace = data.workspaces.find((item) => item.id === workspaceId)
  if (!workspace || workspace.available === false) return true
  if (workspaceRestoreLocks.has(workspaceId)) return true
  if ([...activeTurns.values()].some((turn) => turn.workspaceId === workspaceId)) return true
  if ([...startingTurns].some((id) => data.conversations.find((item) => item.id === id)?.workspaceId === workspaceId)) return true
  return data.works.some((work) => work.workspaceId === workspaceId && work.activity === 'working')
}

async function persistConversationSnapshot(conversation: Conversation): Promise<void> {
  const file = await saveAstraConversationSnapshot(conversation)
  if (conversation.source === 'codex') conversation.astraSnapshotPath = file
  else conversation.sourcePath = file
}

async function attachWorkspaceChangeSet(conversation: Conversation, message: ChatMessage | undefined, baseline: WorkspaceTreeSnapshot | undefined): Promise<void> {
  if (!message || message.changes || !baseline) return
  try {
    const workspace = workspaceForConversation(conversation)
    const changes = await createWorkspaceChangeSet(conversation.workspaceId, message.id, workspace.path, baseline)
    if (changes) message.changes = changes
  } catch {
    return
  }
}

async function createTaskCheckpoint(
  conversation: Conversation,
  input: {
    messageId: string
    kind: TaskCheckpoint['kind']
    label: string
    status: TaskCheckpoint['status']
    stepId?: string
    workspaceTree?: WorkspaceTreeSnapshot | null
    messageSnapshot?: ChatMessage
    pinnedCheckpointId?: string
    runtimeId?: string
    fileCount?: number
    additions?: number
    deletions?: number
  },
): Promise<TaskCheckpoint> {
  const now = new Date().toISOString()
  const checkpoint: TaskCheckpoint = {
    id: crypto.randomUUID(),
    conversationId: conversation.id,
    messageId: input.messageId,
    kind: input.kind,
    label: input.label,
    status: input.status,
    createdAt: now,
    updatedAt: now,
    messageCount: conversation.messages.length,
    ...(input.stepId ? { stepId: input.stepId } : {}),
    ...(input.runtimeId ? { runtimeId: input.runtimeId } : {}),
    ...(input.workspaceTree ? { workspaceTree: input.workspaceTree } : {}),
    ...(input.fileCount !== undefined ? { fileCount: input.fileCount } : {}),
    ...(input.additions !== undefined ? { additions: input.additions } : {}),
    ...(input.deletions !== undefined ? { deletions: input.deletions } : {}),
    ...(!input.workspaceTree ? { unavailableReason: '当前工作区不是 Git 仓库，检查点只保存对话状态。' } : {}),
  }
  const sourceMessage = input.messageSnapshot || conversation.messages.find((item) => item.id === input.messageId)
  if (sourceMessage) {
    try {
      checkpoint.messageSnapshotPath = await saveTaskCheckpointMessage(checkpoint.id, sourceMessage)
    } catch {
      checkpoint.messageSnapshot = structuredClone(sourceMessage)
    }
  } else {
    checkpoint.unavailableReason = '检查点对应的消息快照不可用。'
  }
  if (checkpoint.workspaceTree) {
    try {
      await retainTaskCheckpointTrees(checkpoint)
    } catch {
      delete checkpoint.workspaceTree
      checkpoint.unavailableReason = '无法保留 Git 快照，这个检查点只保存对话状态。'
    }
  }
  const evicted = appendConversationCheckpoint(conversation, checkpoint, input.pinnedCheckpointId)
  await Promise.all(evicted.map((item) => removeTaskCheckpointData(item).catch(() => undefined)))
  return checkpoint
}

async function persistCheckpointState(conversation: Conversation): Promise<void> {
  await persistConversationSnapshot(conversation)
  await store.save()
  await broadcast()
}

async function finalizeTurnCheckpoint(
  conversation: Conversation,
  active: ActiveTurn | undefined,
  status: TaskCheckpoint['status'],
  message?: ChatMessage,
): Promise<void> {
  const checkpoint = conversation.checkpoints?.find((item) => item.id === active?.checkpointId)
    || conversation.checkpoints?.find((item) => item.kind === 'turn_started' && item.status === 'running')
  if (!checkpoint) return
  checkpoint.status = status
  checkpoint.updatedAt = new Date().toISOString()
  checkpoint.messageCount = conversation.messages.length
  const workspace = workspaceForConversation(conversation)
  const tree = await captureWorkspaceTree(workspace.path).catch(() => null)
  if (message?.changes) {
    checkpoint.fileCount = message.changes.fileCount
    checkpoint.additions = message.changes.additions
    checkpoint.deletions = message.changes.deletions
  }
  await createTaskCheckpoint(conversation, {
    messageId: message?.id || checkpoint.messageId,
    kind: status === 'completed' ? 'turn_completed' : status === 'interrupted' ? 'turn_interrupted' : 'turn_failed',
    label: status === 'completed' ? '任务完成' : status === 'interrupted' ? '任务中断' : '任务失败',
    status,
    workspaceTree: tree,
    messageSnapshot: message ? structuredClone(message) : undefined,
    runtimeId: conversation.runtimeId,
    fileCount: checkpoint.fileCount,
    additions: checkpoint.additions,
    deletions: checkpoint.deletions,
  })
}

function conversationChangeSet(conversationId: string, messageId: string): { conversation: Conversation; changes: WorkspaceChangeSet } {
  const conversation = store.getCurrent().conversations.find((item) => item.id === conversationId)
  const changes = conversation?.messages.find((item) => item.id === messageId)?.changes
  if (!conversation || !changes) throw new Error('没有找到这次任务的改动记录。')
  return { conversation, changes }
}

async function bindConversation(
  conversation: Conversation,
  freshRuntime = false,
  execution?: TurnExecutionContext,
): Promise<{ current: AstraProcess; threadId: string; restartedRuntime: boolean; notifications: TurnNotifications }> {
  const workspace = workspaceForConversation(conversation)
  const current = await startProcess(workspace, conversation.id, execution)
  const notifications = new TurnNotifications(
    (method, params) => handleNotification(conversation.id, current, method, params),
    async () => {
      if (activeTurns.get(conversation.id)?.process === current) {
        await failTurn(conversation.id, 'Astra App Server stopped unexpectedly.')
      }
    },
    trackTurnSettlement,
    (error) => console.error('Could not process Astra turn notification:', error),
  )
  current.events.on('notification', (method: string, params: Record<string, unknown>) => notifications.receive(method, params))
  current.events.on('exit', () => {
    liveProcesses.delete(current)
    if (automationProcesses.get(conversation.id) === current) {
      automationProcesses.delete(conversation.id)
      desktopDriver?.releaseConversation(conversation.id)
    }
    notifications.exit()
  })
  let threadId = conversation.runtimeId || conversation.id
  let restartedRuntime = false
  try {
    if (freshRuntime || (conversation.source === 'codex' && !conversation.runtimeId) || (conversation.branchSeed && !conversation.contextSeeded && !conversation.runtimeId)) {
      const result = await startThread(current, workspace)
      threadId = (result.thread as { id?: string })?.id || ''
      if (!threadId) throw new Error('Astra did not return a session ID.')
      conversation.runtimeId = threadId
      conversation.contextSeeded = false
      await store.save()
    } else {
      try {
        await current.request('thread/resume', { threadId })
      } catch (error) {
        if (!canRestartUnrestorableThread(errorText(error))) throw error
        const result = await startThread(current, workspace)
        threadId = (result.thread as { id?: string })?.id || ''
        if (!threadId) throw new Error('Astra did not return a session ID.')
        conversation.runtimeId = threadId
        conversation.contextSeeded = false
        restartedRuntime = true
        await store.save()
      }
    }
  } catch (error) {
    await stopProcessInstance(current)
    throw error
  }
  conversation.resumeUnavailable = false
  return { current, threadId, restartedRuntime, notifications }
}

function streamingMessage(conversation: Conversation): ChatMessage {
  return [...conversation.messages].reverse().find((message) => message.role === 'assistant') || conversation.messages.at(-1)!
}

function messageSteps(message: ChatMessage): NonNullable<ChatMessage['steps']> {
  message.steps ||= []
  return message.steps
}

function runningTool(conversation: Conversation, name: string): ToolCall | undefined {
  return [...conversation.messages].reverse().flatMap((message) => message.tools).reverse().find((tool) => tool.name === name && tool.status === 'running')
}

function clearApprovals(conversationId: string): void {
  for (const [id, entry] of approvals) {
    if (entry.approval.conversationId === conversationId) {
      approvals.delete(id)
      void scheduledTaskService?.clearApproval(id)
      notificationCenter.dismiss(`approval:${id}`)
    }
  }
}

async function denyScheduledApprovals(runId: string): Promise<void> {
  for (const [id, entry] of approvals) {
    if (entry.approval.scheduledRunId !== runId) continue
    approvals.delete(id)
    notificationCenter.dismiss(`approval:${id}`)
    try {
      await entry.process.request('approval/respond', { approvalId: id, decision: 'deny' })
    } catch {
      // The owning turn may already have exited after the run became terminal.
    }
  }
  await scheduledTaskService?.clearApproval(runId, 'denied').catch(() => undefined)
  void broadcast()
}

function notifyTurnResult(
  conversation: Conversation,
  message: ChatMessage | undefined,
  status: 'completed' | 'failed' | 'interrupted',
  collaborationTaskId?: string,
): void {
  if (collaborationTaskId || status === 'interrupted') return
  notificationCenter.notify({
    id: `turn:${conversation.id}:${message?.id || status}:${status}`,
    kind: status === 'completed' ? 'completed' : 'failed',
    title: conversation.title,
    body: status === 'completed' ? '任务已完成，点击查看回答。' : '任务失败，点击查看详情。',
    conversationId: conversation.id,
    messageId: message?.id,
    scheduledTaskId: conversation.scheduledTaskId,
    scheduledRunId: conversation.scheduledRunId,
  }, store.getCurrent().settings)
}

async function settleScheduledConversation(
  conversation: Conversation,
  status: 'completed' | 'failed' | 'interrupted',
  message?: ChatMessage,
  error?: string,
): Promise<void> {
  if (!conversation.scheduledRunId) return
  await scheduledTaskService?.settleConversation(conversation.id, status, message?.text, error)
}

async function createSubagentConversation(
  parent: Conversation,
  stepId: string,
  description: string,
): Promise<Conversation> {
  const data = store.getCurrent()
  const now = new Date().toISOString()
  const name = description.trim() || '子智能体'
  const subagent: Conversation = {
    id: crypto.randomUUID(),
    workspaceId: parent.workspaceId,
    title: name,
    model: parent.model,
    messages: [],
    createdAt: now,
    updatedAt: now,
    source: 'astra',
    sideTask: true,
    parentId: parent.id,
    subagent: {
      name,
      description,
      status: 'running',
      stepId,
    },
  }
  data.subagents.unshift(subagent)
  await persistConversationSnapshot(subagent)
  await store.save()
  return subagent
}

function hasRunningSubagents(conversationId: string): boolean {
  return store.getCurrent().subagents.some((item) => item.parentId === conversationId && item.subagent?.status === 'running')
}

async function syncConversationSubagents(conversationId: string): Promise<void> {
  const existing = subagentSyncs.get(conversationId)
  if (existing) return existing
  const task = (async () => {
    const data = store.getCurrent()
    const parent = data.conversations.find((item) => item.id === conversationId)
    if (!parent) return
    const candidates = data.subagents.filter((item) => item.parentId === conversationId)
    if (candidates.length === 0) return
    const workspace = workspaceForConversation(parent)
    const sessionId = parent.runtimeId || parent.id
    const { stdout } = await runCli(executable, ['session', 'show', sessionId, '--execution', '--transcript', '--run-events'], workspace.path, 20_000)
    const inspection = parseAstraSessionInspection(JSON.parse(stdout))
    const parentRunId = activeTurns.get(conversationId)?.runId
    if (!parentRunId && candidates.some((item) => !item.subagent?.runId)) return
    const runs = inspection.runs.filter((run) => run.depth > 0 && (!parentRunId || run.parentRunId === parentRunId))
    const matched = new Set<string>()
    let changed = false
    const observedAt = new Date().toISOString()
    for (const run of runs) {
      let subagent = candidates.find((item) => item.subagent?.runId === run.runId)
      if (!subagent) {
        subagent = candidates.find((item) => !matched.has(item.id) && !item.subagent?.runId && item.subagent?.status === 'running' && (
          !run.name
          || item.subagent.name === run.name
          || item.title.includes(run.name)
          || run.name.includes(item.title)
        ))
      }
      if (!subagent) continue
      matched.add(subagent.id)
      if (applySubagentInspection(subagent, run, messagesForRun(inspection, run.runId), observedAt)) changed = true
      if (applySubagentStatusToParentStep(parent, subagent, observedAt)) changed = true
    }
    if (!changed) return
    await persistConversationSnapshot(parent)
    for (const subagent of candidates) {
      if (matched.has(subagent.id)) await persistConversationSnapshot(subagent)
    }
    await store.save()
    await broadcast()
  })()
  subagentSyncs.set(conversationId, task)
  try {
    await task
  } finally {
    subagentSyncs.delete(conversationId)
  }
}

function ensureSubagentPolling(conversationId: string): void {
  if (subagentPollers.has(conversationId)) return
  const poll = () => {
    subagentPollers.delete(conversationId)
    void syncConversationSubagents(conversationId).catch(() => undefined).finally(() => {
      if (hasRunningSubagents(conversationId)) {
        subagentPollers.set(conversationId, setTimeout(poll, SUBAGENT_POLL_MS))
      }
    })
  }
  subagentPollers.set(conversationId, setTimeout(poll, 250))
}

function stopSubagentPolling(conversationId: string): void {
  const timer = subagentPollers.get(conversationId)
  if (timer) clearTimeout(timer)
  subagentPollers.delete(conversationId)
}

async function failRunningSubagents(conversationId: string, error: string, status: 'failed' | 'stopped' = 'failed'): Promise<void> {
  const data = store.getCurrent()
  const failed = data.subagents.filter((item) => item.parentId === conversationId && item.subagent?.status === 'running')
  if (failed.length === 0) return
  const now = new Date().toISOString()
  const parent = data.conversations.find((item) => item.id === conversationId)
  for (const subagent of failed) {
    if (!subagent.subagent) continue
    subagent.subagent.status = status
    subagent.subagent.error = error
    subagent.updatedAt = now
    if (parent) applySubagentStatusToParentStep(parent, subagent, now)
    await persistConversationSnapshot(subagent)
  }
  if (parent) await persistConversationSnapshot(parent)
  await store.save()
  await broadcast()
}

async function handleNotification(conversationId: string, current: AstraProcess, method: string, params: Record<string, unknown>): Promise<void> {
  const conversation = store.getCurrent().conversations.find((item) => item.id === conversationId)
  if (!conversation) return
  const active = activeTurns.get(conversationId)
  if (!active || active.process !== current) return
  const resumedOutput = active.quiet
  active.lastActivityAt = Date.now()
  active.quiet = false
  const now = new Date().toISOString()
  conversation.updatedAt = now
  let messageDelta: MessageStreamDelta | undefined

  if (method === 'item/agentMessage/delta') {
    const delta = params.delta
    if (typeof delta !== 'string' || !delta) return
    const message = streamingMessage(conversation)
    if (message.role !== 'assistant') return
    const offset = message.text.length
    if (!offset) startMessageStep(messageSteps(message), now, crypto.randomUUID())
    message.text += delta
    message.status = 'streaming'
    messageDelta = { messageId: message.id, updatedAt: now, offset, text: delta, ...(!offset && { steps: message.steps }) }
  } else if (method === 'item/reasoning/textDelta') {
    const message = streamingMessage(conversation)
    if (message.role !== 'assistant') return
    const delta = params.delta || params.text
    if (typeof delta !== 'string' || !delta) return
    const steps = messageSteps(message)
    const previous = [...steps].reverse().find((step) => step.kind === 'thinking' && step.status === 'running')
    const offset = previous?.detail?.length || 0
    const step = updateThinkingStep(steps, delta, now, previous?.id || crypto.randomUUID())
    message.status = 'streaming'
    messageDelta = {
      messageId: message.id, updatedAt: now, offset, text: (step.detail || '').slice(offset), stepId: step.id,
      ...(!previous && { steps }),
    }
  } else if (method === 'item/started') {
    const item = params.item as { type?: string; name?: string; tool?: string; arguments?: { description?: string }; input?: { description?: string } }
    if (item?.type === 'dynamicToolCall') {
      const message = streamingMessage(conversation)
      if (message.role !== 'assistant') return
      const name = item.name || item.tool || 'tool'
      const description = item.arguments?.description || item.input?.description || ''
      const id = crypto.randomUUID()
      message.tools.push({ id, name, description, status: 'running' })
      const automationAction = /astra-desktop-automate\s+([a-z_]+)/i.exec(description)?.[1]
      const step = startToolStep(messageSteps(message), automationAction || name, description, now, id)
      step.toolName = name
      if (name === 'agent') {
        const controlAction = isSubagentControlAction(description)
        if (controlAction) {
          step.kind = 'tool'
          step.title = '子智能体通信'
        } else {
          const subagent = await createSubagentConversation(conversation, id, description.replace(/^Spawn agent:\s*/i, ''))
          linkSubagentStep(message.steps, id, subagent.id)
          await persistConversationSnapshot(conversation)
          ensureSubagentPolling(conversationId)
        }
      }
    }
  } else if (method === 'item/completed') {
    const item = params.item as { type?: string; text?: string; name?: string; tool?: string; durationMs?: number }
    if (item?.type === 'agentMessage' && typeof item.text === 'string') {
      const message = streamingMessage(conversation)
      if (message.role !== 'assistant') return
      message.text = item.text
      message.status = 'completed'
      completeMessageStep(messageSteps(message), now)
    } else if (item?.type === 'dynamicToolCall') {
      const name = item.name || item.tool || ''
      const message = streamingMessage(conversation)
      const tool = runningTool(conversation, name)
      if (tool) {
        tool.status = 'completed'
        tool.durationMs = item.durationMs
      }
      const steps = messageSteps(message)
      const latest = [...steps].reverse().find((step) => step.toolName === name && step.status === 'running')
      if (latest?.kind !== 'subagent') completeToolStep(steps, name, item.durationMs, now)
      const messageSnapshot = structuredClone(message)
      const pinnedCheckpointId = active?.checkpointId || conversation.checkpoints?.find((checkpoint) => checkpoint.kind === 'turn_started' && checkpoint.status === 'running')?.id
      const tree = await captureWorkspaceTree(workspaceForConversation(conversation).path).catch(() => null)
      await createTaskCheckpoint(conversation, {
        messageId: message.id,
        stepId: latest?.id,
        kind: 'step_completed',
        label: tool?.description || name || '工具步骤',
        status: 'completed',
        workspaceTree: tree,
        messageSnapshot,
        pinnedCheckpointId,
        runtimeId: conversation.runtimeId,
      })
      await persistCheckpointState(conversation)
    }
  } else if (method === 'turn/runtimeFeedback') {
    const feedback = params.runtimeFeedback as { identity?: { run_id?: string } } | undefined
    if (active && typeof feedback?.identity?.run_id === 'string') active.runId = feedback.identity.run_id
    const measuredContext = parseRuntimeFeedbackContext(params)
    if (measuredContext) mergeRuntimeContext(conversation, measuredContext)
  } else if (method === 'thread/tokenUsage/updated') {
    const last = (params.tokenUsage as { last?: { inputTokens?: number; outputTokens?: number } })?.last
    const message = streamingMessage(conversation)
    if (last && message.role === 'assistant') {
      message.usage = { input: last.inputTokens || 0, output: last.outputTokens || 0 }
    }
  } else if (method === 'approval/requested') {
    const request = params.approval as Omit<Approval, 'conversationId'> | undefined
    if (!request?.id) return
    const approval: Approval = {
      ...request,
      conversationId,
      scheduledTaskId: active?.scheduledTaskId || conversation.scheduledTaskId,
      scheduledRunId: active?.scheduledRunId || conversation.scheduledRunId,
    }
    approvals.set(approval.id, { approval, process: current })
    if (approval.scheduledRunId) void scheduledTaskService?.noteApproval(approval).catch(() => undefined)
    window?.webContents.send('astra:approval', approval)
    notificationCenter.notify({
      id: `approval:${approval.id}`,
      kind: 'approval',
      title: conversation.title,
      body: `需要审批：${approval.header || approval.tool}`.slice(0, 160),
      conversationId,
      approvalId: approval.id,
      scheduledTaskId: approval.scheduledTaskId,
      scheduledRunId: approval.scheduledRunId,
    }, store.getCurrent().settings)
  } else if (method === 'turn/completed') {
    const status = String(params.status || 'failed')
    const interrupted = isIntentionalInterruption(status, interruptedTurns.has(conversationId))
    const message = [...conversation.messages].reverse().find((item) => item.role === 'assistant')
    let outcomeMessage = message
    if (message) {
      if (status === 'completed') message.status = 'completed'
      else if (interrupted) message.status = 'interrupted'
      else if (message.status === 'streaming') message.status = 'interrupted'
      completeRunningSteps(messageSteps(message), status === 'completed' ? 'completed' : 'failed', now)
    }
    if (status !== 'completed') {
      const detail = params.error as { message?: string } | undefined
      outcomeMessage = {
        id: crypto.randomUUID(),
        role: 'system',
        text: interrupted
          ? 'Task stopped.'
          : detail?.message
            ? describeTurnError(detail.message)
            : 'Astra task failed.',
        createdAt: now,
        status: interrupted ? 'interrupted' : 'failed',
        tools: [],
      }
      conversation.messages.push(outcomeMessage)
    }
    const outcome = status === 'completed' ? 'completed' : interrupted ? 'interrupted' : 'failed'
    const collaborationError = outcome === 'completed'
      ? undefined
      : String((params.error as { message?: string } | undefined)?.message || message?.text || 'Astra task failed.')
    try {
      await finishCollaborationTask(active.collaborationTaskId, outcome, message?.text, collaborationError)
      notifyTurnResult(conversation, outcomeMessage, outcome, active.collaborationTaskId)
      await settleScheduledConversation(conversation, outcome, message || outcomeMessage, collaborationError)
      if (store.getCurrent().settings.activeConversationId !== conversationId) conversation.unread = true
      if (store.getCurrent().subagents.some((item) => item.parentId === conversationId)) {
        await syncConversationSubagents(conversationId).catch(() => failRunningSubagents(conversationId, '无法读取子智能体最终状态。'))
        if (hasRunningSubagents(conversationId)) {
          await failRunningSubagents(conversationId, outcome === 'completed' ? '子智能体未返回最终状态。' : '主任务已停止。', outcome === 'completed' ? 'failed' : 'stopped')
        }
      }
      await attachWorkspaceChangeSet(conversation, message, active.changeBaseline || startingTurnBaselines.get(conversationId))
      await finalizeTurnCheckpoint(conversation, active, outcome, message)
      await persistConversationSnapshot(conversation)
      await store.save()
    } finally {
      stopSubagentPolling(conversationId)
      activeTurns.delete(conversationId)
      interruptedTurns.delete(conversationId)
      clearApprovals(conversationId)
      setRunning()
      await stopProcessInstance(current)
      emitEvent(conversationId, method, params)
      void broadcast()
    }
    if (outcome === 'completed') {
      try {
        workspaceMemories().offerCandidates(conversation)
      } catch {
        // Candidate extraction must never change the completed task state.
      }
      await delay(150)
      await drainQueuedMessages(conversationId).catch(() => undefined)
    }
    return
  } else if (method === 'error') {
    const message = streamingMessage(conversation)
    const text = String(params.message || 'Astra reported an error.')
    if (interruptedTurns.has(conversationId) && message?.role === 'assistant') {
      message.status = 'interrupted'
      completeRunningSteps(messageSteps(message), 'failed', now)
    } else if (message?.role === 'assistant' && message.status === 'streaming') {
      message.status = 'failed'
      message.text += `${message.text ? '\n\n' : ''}> ${text}`
      completeRunningSteps(messageSteps(message), 'failed', now)
    }
  } else if (method === 'warning') {
    conversation.messages.push({
      id: crypto.randomUUID(),
      role: 'system',
      text: String(params.message || 'Astra warning.'),
      createdAt: now,
      status: 'completed',
      tools: [],
    })
  }
  emitEvent(conversationId, method, params, messageDelta)
  if (!messageDelta || resumedOutput) void broadcast()
}

async function failTurn(conversationId: string, text: string, assistantMessageId?: string): Promise<void> {
  const active = activeTurns.get(conversationId)
  const changeBaseline = active?.changeBaseline || startingTurnBaselines.get(conversationId)
  const interrupted = interruptedTurns.delete(conversationId)
  activeTurns.delete(conversationId)
  clearApprovals(conversationId)
  stopSubagentPolling(conversationId)
  await failRunningSubagents(conversationId, text, 'stopped')
  const conversation = store.getCurrent().conversations.find((item) => item.id === conversationId)
  const message = conversation
    ? assistantMessageId
      ? conversation.messages.find((item) => item.id === assistantMessageId && item.role === 'assistant')
      : [...conversation.messages].reverse().find((item) => item.role === 'assistant')
    : undefined
  const streaming = message?.status === 'streaming'
  if (!active && !streaming) return
  let outcomeMessage = message
  if (conversation && message && streaming) {
    message.status = interrupted ? 'interrupted' : 'failed'
    completeRunningSteps(messageSteps(message), 'failed', new Date().toISOString())
  }
  if (conversation) {
    outcomeMessage = {
      id: crypto.randomUUID(),
      role: 'system',
      text: interrupted ? 'Task stopped.' : text,
      createdAt: new Date().toISOString(),
      status: interrupted ? 'interrupted' : 'failed',
      tools: [],
    }
    conversation.messages.push(outcomeMessage)
    conversation.updatedAt = new Date().toISOString()
    if (message?.status === 'streaming') await attachWorkspaceChangeSet(conversation, message, changeBaseline)
    await finalizeTurnCheckpoint(conversation, active, interrupted ? 'interrupted' : 'failed', message)
    await persistConversationSnapshot(conversation)
    await store.save()
  }
  await finishCollaborationTask(active?.collaborationTaskId, interrupted ? 'interrupted' : 'failed', undefined, text)
  if (conversation) {
    notifyTurnResult(conversation, outcomeMessage, interrupted ? 'interrupted' : 'failed', active?.collaborationTaskId)
    await settleScheduledConversation(conversation, interrupted ? 'interrupted' : 'failed', outcomeMessage, text)
  }
  setRunning()
  void broadcast()
}

const turnStallWatchdog = setInterval(() => {
  if (markQuietTurns(activeTurns.values(), Date.now(), TURN_STALL_TIMEOUT_MS)) void broadcast()
}, TURN_STALL_CHECK_MS)
turnStallWatchdog.unref()

async function listAstraHistory(): Promise<AstraHistoryItem[]> {
  const data = await store.load()
  const items: AstraHistoryItem[] = []
  for (const sourcePath of await listAstraJournals()) {
    const journal = await readAstraJournal(sourcePath)
    if (!journal || data.deletedConversationIds.includes(journal.id)) continue
    const existing = data.conversations.find((conversation) => conversation.id === journal.id || conversation.runtimeId === journal.id || conversation.sourcePath === sourcePath)
    items.push({
      id: journal.id,
      sourcePath,
      title: journal.title,
      preview: (journal.messages.find((message) => message.role === 'user') || journal.messages[0]).text.slice(0, 240),
      createdAt: journal.createdAt,
      updatedAt: journal.updatedAt,
      messageCount: journal.messages.length,
      status: existing ? (activeTurns.has(existing.id) || startingTurns.has(existing.id) ? 'running' : 'update') : 'new',
    })
  }
  return items
}

async function importHistory(sourcePaths: string[]): Promise<{ imported: number; updated: number }> {
  const selectedPaths = resolveAstraJournalSelection(await listAstraJournals(), sourcePaths)
  if (selectedPaths.length === 0) return { imported: 0, updated: 0 }
  const data = await store.load()
  const workspace = activeWorkspace()
  let imported = 0
  let updated = 0
  for (const sourcePath of selectedPaths) {
    const journal = await readAstraJournal(sourcePath)
    if (!journal) continue
    if (data.deletedConversationIds.includes(journal.id)) continue
    const existing = data.conversations.find((conversation) => conversation.id === journal.id || conversation.runtimeId === journal.id || conversation.sourcePath === sourcePath)
    if (existing) {
      if (activeTurns.has(existing.id) || startingTurns.has(existing.id)) continue
      existing.source = 'astra'
      if (journal.messages.length >= existing.messages.length) {
        existing.messages = journal.messages
        existing.model = journal.model
        existing.title = journal.title
        existing.createdAt = journal.createdAt
        existing.updatedAt = journal.updatedAt
      }
      existing.sourcePath = await saveAstraConversationSnapshot(existing)
      updated += 1
      continue
    }
    const conversation: Conversation = {
      id: journal.id,
      workspaceId: workspace.id,
      title: journal.title,
      model: journal.model,
      messages: journal.messages,
      createdAt: journal.createdAt,
      updatedAt: journal.updatedAt,
      source: 'astra',
    }
    conversation.sourcePath = await saveAstraConversationSnapshot(conversation)
    data.conversations.unshift(conversation)
    imported += 1
  }
  data.conversations.sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
  await store.save()
  await broadcast()
  return { imported, updated }
}

let codexImportMutation = false

async function withCodexImportMutation<T>(run: () => Promise<T>): Promise<T> {
  if (codexImportMutation) throw new Error('Codex 导入数据正在处理，请稍后重试。')
  codexImportMutation = true
  try {
    return await run()
  } finally {
    codexImportMutation = false
  }
}

async function importCodex(options: CodexImportOptions = {}): Promise<CodexImportResult> {
  const data = await store.load()
  let latestProgress: CodexImportProgress = { phase: 'preparing', current: 0, startedAt: new Date().toISOString() }
  const reportProgress = (progress: CodexImportProgress) => {
    latestProgress = progress
    if (window && !window.isDestroyed()) window.webContents.send('astra:codexImportProgress', progress)
  }
  const result = await importCodexSnapshot(data, () => store.save(), options, reportProgress)
  reportProgress({ ...latestProgress, phase: 'finalizing' })
  if (options.resources?.memories !== false) {
    try {
      const imported = JSON.parse(await readFile(path.join(codexImportRoot(), 'memories.json'), 'utf8')) as {
        memories?: Array<{ threadId?: unknown; memory?: unknown }>
      }
      const existingByWorkspace = new Map<string, Set<string>>()
      for (const memory of imported.memories || []) {
        if (typeof memory.threadId !== 'string' || typeof memory.memory !== 'string' || !memory.memory.trim()) continue
        const conversation = data.conversations.find((item) => item.id === `codex:${memory.threadId}`)
        if (!conversation) continue
        let existing = existingByWorkspace.get(conversation.workspaceId)
        if (!existing) {
          existing = new Set(workspaceMemories().listMemories(conversation.workspaceId).map((item) => item.content.trim()))
          existingByWorkspace.set(conversation.workspaceId, existing)
        }
        const content = memory.memory.trim()
        if (existing.has(content)) continue
        workspaceMemories().createMemory(conversation.workspaceId, 'decision', content, {
          conversationId: conversation.id,
          candidate: true,
        })
        existing.add(content)
      }
    } catch {
      // Older Codex snapshots may not contain a memory export.
    }
  }
  await broadcast()
  reportProgress({
    ...latestProgress,
    phase: 'completed',
    current: latestProgress.total ?? latestProgress.current,
    phaseCurrent: latestProgress.total ?? latestProgress.current,
    phaseTotal: latestProgress.total,
  })
  return result
}

async function resetCodexImport(): Promise<{ removedWorkspaces: number; removedConversations: number; worktreeWarnings: string[] }> {
  const data = await store.load()
  const importedWorkspaceIds = new Set(data.workspaces
    .filter(isCodexWorkspace)
    .map((workspace) => workspace.id))
  const conversationIds = data.conversations
    .filter((conversation) => conversation.source === 'codex' || importedWorkspaceIds.has(conversation.workspaceId))
    .map((conversation) => conversation.id)
  if (conversationIds.some((id) => activeTurns.has(id) || startingTurns.has(id))) {
    throw new Error('请先停止 Codex 导入会话中的任务，再清除导入数据。')
  }
  if (conversationIds.length > 0) await deleteConversations(conversationIds)

  const current = await store.load()
  current.workspaces = current.workspaces.filter((workspace) => !importedWorkspaceIds.has(workspace.id))
  for (const workspaceId of importedWorkspaceIds) workspaceMemories().clearMemories(workspaceId)
  workspaceMemories().deleteCodexImportData(importedWorkspaceIds)
  current.subagents = current.subagents.filter((conversation) => !importedWorkspaceIds.has(conversation.workspaceId))
  current.collaborationTasks = current.collaborationTasks.filter((task) => !importedWorkspaceIds.has(task.workspaceId))
  current.works = current.works.filter((work) => !importedWorkspaceIds.has(work.workspaceId))
  current.scheduledTasks = current.scheduledTasks.filter((task) => !importedWorkspaceIds.has(task.workspaceId))
  current.scheduledRuns = current.scheduledRuns.filter((run) => !importedWorkspaceIds.has(run.workspaceId))
  current.codexImport = null
  current.deletedConversationIds = []
  if (current.workspaces.length === 0) {
    const home = app.getPath('home')
    current.workspaces = [{ id: crypto.randomUUID(), path: home, name: workspaceDefinition(home).name, available: true }]
  }
  if (importedWorkspaceIds.has(current.settings.activeWorkspaceId)) {
    current.settings.activeWorkspaceId = current.workspaces[0].id
    current.settings.activeConversationId = null
  }
  if (!current.workspaces.some((workspace) => workspace.id === current.settings.activeWorkspaceId)) {
    current.settings.activeWorkspaceId = current.workspaces[0].id
  }
  if (current.settings.activeConversationId && !current.conversations.some((conversation) => conversation.id === current.settings.activeConversationId)) {
    current.settings.activeConversationId = current.conversations.find((conversation) => conversation.workspaceId === current.settings.activeWorkspaceId && !conversation.archivedAt)?.id || null
  }
  const worktreeWarnings = await resetCodexImportFiles()
  await resetImportedCodexResources()
  codexRecoveryAttempted = false
  await store.save()
  await broadcast()
  return { removedWorkspaces: importedWorkspaceIds.size, removedConversations: conversationIds.length, worktreeWarnings }
}

async function getWorkspaceBriefing(workspaceId?: string) {
  await hydrateConversations()
  const data = await store.load()
  const workspace = (workspaceId
    ? data.workspaces.find((item) => item.id === workspaceId)
    : activeWorkspace()) || data.workspaces[0]
  if (!workspace) throw new Error('工作区不存在。')
  const [memories, project] = await Promise.all([
    Promise.resolve(workspaceMemories().listMemories(workspace.id)),
    readProjectKnowledge(workspace.path),
  ])
  return buildWorkspaceBriefing(workspace, memories, data.conversations, project)
}

async function searchConversations(query: string, allWorkspaces = false) {
  await hydrateConversations()
  const data = await store.load()
  workspaceMemories().syncConversations(data.conversations.filter((conversation) => conversation.messages.length > 0), data.workspaces)
  return workspaceMemories().searchConversations(String(query || '').slice(0, 500), allWorkspaces ? null : activeWorkspace().id)
}

async function referenceConversations(ids: string[]): Promise<Conversation> {
  const uniqueIds = [...new Set(ids)]
  if (uniqueIds.length === 0) throw new Error('请选择至少一个要引用的会话。')
  if (uniqueIds.length > 5) throw new Error('每个新任务最多引用 5 个会话。')
  await hydrateConversations()
  const data = await store.load()
  const references = uniqueIds.map((id) => {
    const conversation = data.conversations.find((item) => item.id === id)
    if (!conversation) throw new Error('部分引用会话不存在。')
    return conversationReference(conversation, workspaceForConversation(conversation))
  })
  const conversation = await createConversation()
  conversation.references = [
    ...(conversation.references || []).filter((reference) => !uniqueIds.includes(reference.conversationId)),
    ...references,
  ].slice(-5)
  await store.save()
  await broadcast()
  return conversation
}

async function attachConversationReferences(conversationId: string, ids: string[]): Promise<Conversation> {
  const uniqueIds = [...new Set(ids)]
  if (uniqueIds.length === 0 || uniqueIds.length > 5) throw new Error('每次最多引用 5 个会话。')
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  if (!conversation) throw new Error('当前对话不存在。')
  const references = uniqueIds.map((id) => {
    if (id === conversationId) throw new Error('不能引用当前对话自身。')
    const source = data.conversations.find((item) => item.id === id)
    if (!source) throw new Error('部分引用会话不存在。')
    return conversationReference(source, workspaceForConversation(source))
  })
  conversation.references = [
    ...(conversation.references || []).filter((reference) => !uniqueIds.includes(reference.conversationId)),
    ...references,
  ].slice(-5)
  conversation.referencesSeeded = false
  await persistConversationSnapshot(conversation)
  await store.save()
  await broadcast()
  return conversation
}

async function finishCollaborationTask(
  taskId: string | undefined,
  status: CollaborationTask['status'],
  result?: string,
  error?: string,
): Promise<void> {
  if (!taskId) return
  const data = store.getCurrent()
  const task = data.collaborationTasks.find((item) => item.id === taskId)
  if (!task || ['completed', 'failed', 'interrupted'].includes(task.status)) return
  const now = new Date().toISOString()
  task.status = status
  task.updatedAt = now
  task.result = result?.slice(0, 4_000)
  task.error = error?.slice(0, 1_000)
  const origin = data.conversations.find((item) => item.id === task.originConversationId)
  const target = data.conversations.find((item) => item.id === task.targetConversationId)
  let receipt: ChatMessage | undefined
  if (origin) {
    receipt = {
      id: crypto.randomUUID(),
      role: 'system',
      text: [
        `协作回传 · ${target?.title || '目标对话'} · ${status === 'completed' ? '已完成' : status === 'interrupted' ? '已停止' : '失败'}`,
        `任务 ID：${task.id}`,
        (error || result || '目标对话已结束。').slice(0, 4_000),
      ].join('\n\n'),
      createdAt: now,
      status: status === 'failed' ? 'failed' : status === 'interrupted' ? 'interrupted' : 'completed',
      tools: [],
      collaborationTaskId: task.id,
    }
    origin.messages.push(receipt)
    origin.updatedAt = now
    if (data.settings.activeConversationId !== origin.id) origin.unread = true
    await persistConversationSnapshot(origin)
  }
  await store.save()
  if (origin && receipt) {
    const statusLabel = status === 'completed' ? '已完成' : status === 'interrupted' ? '已停止' : '失败'
    notificationCenter.notify({
      id: `collaboration:${task.id}`,
      kind: 'collaboration',
      title: origin.title,
      body: `协作任务已返回：${target?.title || '目标对话'} · ${statusLabel}`.slice(0, 160),
      conversationId: origin.id,
      messageId: receipt.id,
    }, data.settings)
  }
  await broadcast()
}

async function dispatchConversationInstruction(
  originConversationId: string,
  targetConversationId: string,
  instruction: string,
  requestId?: string,
  retryOf?: string,
): Promise<CollaborationTask> {
  const pendingKey = requestId ? `${originConversationId}:${requestId}` : ''
  if (pendingKey) {
    const pending = pendingCollaborationDispatches.get(pendingKey)
    if (pending) return pending
  }
  const operation = performCollaborationDispatch(originConversationId, targetConversationId, instruction, requestId, retryOf)
  if (pendingKey) pendingCollaborationDispatches.set(pendingKey, operation)
  try {
    return await operation
  } finally {
    if (pendingKey && pendingCollaborationDispatches.get(pendingKey) === operation) {
      pendingCollaborationDispatches.delete(pendingKey)
    }
  }
}

async function performCollaborationDispatch(
  originConversationId: string,
  targetConversationId: string,
  instruction: string,
  requestId?: string,
  retryOf?: string,
): Promise<CollaborationTask> {
  await hydrateConversations()
  const data = await store.load()
  if (requestId && !/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,99}$/.test(requestId)) throw new Error('协作请求 ID 格式不正确。')
  if (requestId) {
    const existing = data.collaborationTasks.find((task) => task.id === requestId)
    if (existing) {
      if (existing.originConversationId !== originConversationId) throw new Error('协作请求 ID 已属于其他来源对话。')
      return existing
    }
  }
  const origin = data.conversations.find((item) => item.id === originConversationId)
  const target = data.conversations.find((item) => item.id === targetConversationId)
  const depth = validateCollaborationDispatch(origin, target, instruction, data.collaborationTasks)
  const now = new Date().toISOString()
  const task: CollaborationTask = {
    id: requestId || crypto.randomUUID(),
    originConversationId,
    targetConversationId,
    workspaceId: target!.workspaceId,
    instruction: instruction.trim(),
    status: 'queued',
    depth,
    createdAt: now,
    updatedAt: now,
    ...(retryOf ? { retryOf } : {}),
  }
  data.collaborationTasks.unshift(task)
  data.collaborationTasks = data.collaborationTasks.slice(0, 200)
  target!.messages.push({
    id: crypto.randomUUID(),
    role: 'user',
    text: task.instruction,
    createdAt: now,
    status: 'queued',
    tools: [],
    collaborationTaskId: task.id,
  })
  target!.updatedAt = now
  await persistConversationSnapshot(target!)
  await store.save()
  await broadcast()
  await drainQueuedMessages(targetConversationId).catch(() => undefined)
  return data.collaborationTasks.find((item) => item.id === task.id) || task
}

async function interruptConversation(conversationId: string): Promise<void> {
  const active = activeTurns.get(conversationId)
  if (!active) {
    if (startingTurns.has(conversationId)) throw new Error('目标对话正在启动，请稍后取消。')
    return
  }
  interruptedTurns.add(conversationId)
  try {
    await active.process.request('turn/interrupt', { threadId: active.threadId, turnId: active.turnId })
  } catch (error) {
    interruptedTurns.delete(conversationId)
    throw error
  }
}

async function interruptTurnForQuit(active: ActiveTurn): Promise<void> {
  interruptedTurns.add(active.conversationId)
  try {
    await active.process.request('turn/interrupt', {
      threadId: active.threadId,
      turnId: active.turnId,
    }, 10_000)
  } catch (error) {
    if (activeTurns.get(active.conversationId) === active) {
      interruptedTurns.delete(active.conversationId)
      throw error
    }
  }
}

async function pauseTasksForQuit(): Promise<void> {
  pausingForQuit = true
  try {
    await pauseRunningTurns({
      activeTurns,
      startingTurns,
      settlements: turnSettlements,
      interruptTurn: interruptTurnForQuit,
    })
  } catch (error) {
    pausingForQuit = false
    throw error
  }
}

async function cancelCollaborationTask(taskId: string): Promise<CollaborationTask> {
  const data = await store.load()
  const task = data.collaborationTasks.find((item) => item.id === taskId)
  if (!task) throw new Error('协作任务不存在。')
  if (['completed', 'failed', 'interrupted'].includes(task.status)) return task
  const target = data.conversations.find((item) => item.id === task.targetConversationId)
  if (!target) throw new Error('目标对话不存在。')
  if (task.status === 'queued') {
    const queued = target.messages.find((message) => message.collaborationTaskId === task.id && message.status === 'queued')
    if (queued) await cancelQueuedMessage(target.id, queued.id)
    else await finishCollaborationTask(task.id, 'interrupted', undefined, '协作任务已取消。')
  } else {
    await interruptConversation(target.id)
  }
  const latest = data.collaborationTasks.find((item) => item.id === taskId)
  return latest || task
}

async function retryCollaborationTask(taskId: string): Promise<CollaborationTask> {
  const data = await store.load()
  const task = data.collaborationTasks.find((item) => item.id === taskId)
  if (!task) throw new Error('协作任务不存在。')
  if (!['failed', 'interrupted'].includes(task.status)) throw new Error('只有失败或已停止的任务可以重试。')
  return dispatchConversationInstruction(task.originConversationId, task.targetConversationId, task.instruction, undefined, task.id)
}

async function continueCollaborationTask(taskId: string): Promise<Conversation> {
  await hydrateConversations()
  const data = await store.load()
  const task = data.collaborationTasks.find((item) => item.id === taskId)
  if (!task) throw new Error('协作任务不存在。')
  if (task.status !== 'completed') throw new Error('只有已完成的结果才能继续审阅。')
  const origin = data.conversations.find((item) => item.id === task.originConversationId)
  if (!origin) throw new Error('来源对话不存在。')
  if (origin.archivedAt || origin.resumeUnavailable) throw new Error('来源对话当前无法继续。')
  const now = new Date().toISOString()
  origin.messages.push({
    id: crypto.randomUUID(),
    role: 'user',
    text: '请审阅这次协作结果并继续。',
    createdAt: now,
    status: 'queued',
    tools: [],
    continuationOfTaskId: task.id,
  })
  origin.updatedAt = now
  await persistConversationSnapshot(origin)
  await store.save()
  await broadcast()
  await drainQueuedMessages(origin.id)
  return origin
}

async function handleCollaborationRequest(request: CollaborationRequest): Promise<unknown> {
  const session = collaborationSessions.get(request.originConversationId)
  if (!session || session.token !== request.sessionToken) {
    throw new Error('协作身份验证失败，请使用当前对话提供的协作命令。')
  }
  await hydrateConversations()
  const data = await store.load()
  const origin = data.conversations.find((item) => item.id === request.originConversationId)
  if (!origin) throw new Error('来源对话不存在或已被删除。')
  if (request.command === 'list') {
    return data.conversations.filter((conversation) => conversation.workspaceId === origin.workspaceId)
      .map((conversation) => ({
        ...conversationListItem(conversation, activeTurns.has(conversation.id) || startingTurns.has(conversation.id)),
        self: conversation.id === origin.id,
        dispatchEligible: conversation.id !== origin.id && !conversation.archivedAt && !conversation.sideTask && !conversation.resumeUnavailable,
      }))
  }
  if (request.command === 'read') {
    const target = data.conversations.find((item) => item.id === request.args[0] && item.workspaceId === origin.workspaceId)
    if (!target) throw new Error('目标对话不存在或不在当前工作区。')
    return conversationReadout(target, activeTurns.has(target.id) || startingTurns.has(target.id))
  }
  if (request.command === 'send') {
    return dispatchConversationInstruction(origin.id, String(request.args[0] || ''), request.args.slice(1).join(' '), request.requestId)
  }
  if (request.command === 'status') {
    const task = data.collaborationTasks.find((item) => item.id === request.args[0] && item.originConversationId === origin.id)
    if (!task) throw new Error('协作任务不存在或不属于当前对话。')
    return task
  }
  throw new Error('未知协作命令。')
}

async function startCollaborationServer(): Promise<void> {
  if (collaborationServer) return
  if (collaborationServerStart) return collaborationServerStart
  collaborationServiceStatus = { state: 'starting', detail: '协作服务正在启动。', updatedAt: new Date().toISOString() }
  const operation = (async () => {
    const socketPath = path.join(app.getPath('userData'), 'conversation-collaboration.sock')
    const cli = await ensureCollaborationCli(app.getPath('userData'))
    const server = new ConversationCollaborationServer(socketPath, handleCollaborationRequest, (error) => {
      collaborationServiceStatus = { state: 'error', detail: errorText(error), updatedAt: new Date().toISOString() }
      collaborationSocket = ''
      collaborationCli = ''
      if (collaborationServer === server) collaborationServer = null
      void server.stop()
      void broadcast()
    })
    try {
      await server.start()
    } catch (error) {
      collaborationServiceStatus = { state: 'error', detail: errorText(error), updatedAt: new Date().toISOString() }
      collaborationServer = null
      collaborationSocket = ''
      collaborationCli = ''
      throw error
    }
    collaborationSocket = socketPath
    collaborationCli = cli
    collaborationServer = server
    collaborationServiceStatus = { state: 'running', detail: '本机协作服务运行正常。', updatedAt: new Date().toISOString() }
  })()
  collaborationServerStart = operation
  try {
    await operation
  } finally {
    if (collaborationServerStart === operation) collaborationServerStart = null
  }
}

async function retryCollaborationService(): Promise<CapabilityCenterSnapshot> {
  const server = collaborationServer
  collaborationServer = null
  collaborationSocket = ''
  collaborationCli = ''
  if (server) await server.stop()
  await startCollaborationServer()
  await capabilityEventStore().append({
    source: '协作服务',
    action: '重新启动',
    status: 'success',
    detail: '本机协作服务已恢复。',
  })
  await broadcast()
  return getCapabilityCenter()
}

async function recoverCollaborationTasksAfterRestart(): Promise<void> {
  await hydrateConversations()
  const data = await store.load()
  for (const conversation of data.conversations) {
    if (interruptRecoveredConversationRuntime(conversation)) await persistConversationSnapshot(conversation)
  }
  const plan = planCollaborationRecovery(data.conversations, data.collaborationTasks)
  for (const task of plan.interruptTasks) {
    await finishCollaborationTask(task.taskId, 'interrupted', undefined, task.reason)
  }
  if (plan.resumeConversationIds.length > 0) {
    await capabilityEventStore().append({
      source: '协作服务',
      action: '恢复排队任务',
      status: 'success',
      detail: `发现 ${plan.resumeConversationIds.length} 个包含未开始协作任务的目标对话。`,
    })
  }
  if (!executable) return
  await Promise.allSettled(plan.resumeConversationIds.map((conversationId) => drainQueuedMessages(conversationId)))
}

async function createConversation(): Promise<Conversation> {
  const data = await store.load()
  const workspace = activeWorkspace()
  const pending = conversationCreations.get(workspace.id)
  if (pending) return pending
  const creation = (async (): Promise<Conversation> => {
    await hydrateConversations()
    const busyIds = new Set([...activeTurns.keys(), ...startingTurns.keys()])
    const empty = findEmptyConversation(data.conversations, workspace.id, data.settings.activeConversationId, busyIds)
    if (empty) {
      empty.unread = false
      data.settings.activeWorkspaceId = workspace.id
      data.settings.activeConversationId = empty.id
      await store.save()
      await broadcast()
      return empty
    }
    const id = await startNativeThreadId(workspace)
    const now = new Date().toISOString()
    const conversation: Conversation = {
      id,
      workspaceId: workspace.id,
      title: 'New conversation',
      model: data.settings.model,
      messages: [],
      createdAt: now,
      updatedAt: now,
      source: 'astra',
      resumeUnavailable: false,
    }
    data.conversations.unshift(conversation)
    data.settings.activeWorkspaceId = workspace.id
    data.settings.activeConversationId = id
    await store.save()
    await broadcast()
    return conversation
  })()
  conversationCreations.set(workspace.id, creation)
  try {
    return await creation
  } finally {
    if (conversationCreations.get(workspace.id) === creation) conversationCreations.delete(workspace.id)
  }
}

async function startTurn(
  conversation: Conversation,
  prompt: string,
  attachments: FileAttachment[],
  queuedMessageId?: string,
  freshRuntime = false,
  allowWorkspaceRestore = false,
  execution?: TurnExecutionContext,
): Promise<void> {
  const conversationId = conversation.id
  if (pausingForQuit) throw new Error('Astra Desktop 正在暂停任务并退出。')
  if (activeTurns.has(conversationId) || startingTurns.has(conversationId)) throw new Error('This conversation is still working on the previous task.')
  const restoreOwner = workspaceRestoreLocks.get(workspaceForConversation(conversation).id)
  if (restoreOwner && restoreOwner !== conversationId && !allowWorkspaceRestore) {
    throw new Error('工作区正在恢复检查点，请稍后再开始任务。')
  }
  interruptedTurns.delete(conversationId)
  const queuedMessage = queuedMessageId
    ? conversation.messages.find((message) => message.id === queuedMessageId && message.role === 'user' && message.status === 'queued')
    : undefined
  if (queuedMessageId && !queuedMessage) throw new Error('Queued message not found.')
  startingTurns.add(conversationId)
  let current: AstraProcess | null = null
  let pendingUserMessageId: string | undefined
  let assistantMessageId: string | undefined
  let turnCheckpointId: string | undefined
  try {
    const data = await store.load()
    const effectiveExecution = resolveTurnExecutionContext(data.settings, execution)
    if (effectiveExecution.scheduledRunId) await assertScheduledRunActive(effectiveExecution.scheduledRunId)
    const collaborationTask = queuedMessage?.collaborationTaskId
      ? data.collaborationTasks.find((task) => task.id === queuedMessage.collaborationTaskId)
      : undefined
    const continuationTask = queuedMessage?.continuationOfTaskId
      ? data.collaborationTasks.find((task) => task.id === queuedMessage.continuationOfTaskId)
      : undefined
    if (collaborationTask) {
      collaborationTask.status = 'running'
      collaborationTask.updatedAt = new Date().toISOString()
    }
    const origin = collaborationTask ? data.conversations.find((item) => item.id === collaborationTask.originConversationId) : undefined
    const continuationTarget = continuationTask ? data.conversations.find((item) => item.id === continuationTask.targetConversationId) : undefined
    const requestText = collaborationTask
      ? collaborationInstructionPrompt(collaborationTask, origin?.title || '来源对话')
      : continuationTask
        ? collaborationContinuationPrompt(continuationTask, continuationTarget?.title || '目标对话', prompt)
      : prompt || '请阅读这些文件，总结关键内容。'
    const codexSeed = conversation.source === 'codex' && !conversation.contextSeeded
    const branchSeed = conversation.branchSeed && !conversation.contextSeeded
    const workspaceSeed = shouldSeedWorkspaceContext(conversation)
    const sideTaskParent = conversation.sideTask && conversation.parentId && !conversation.contextSeeded
      ? data.conversations.find((item) => item.id === conversation.parentId)
      : undefined
    const referenceSeed = !codexSeed && !branchSeed && !workspaceSeed && !sideTaskParent && !conversation.referencesSeeded && Boolean(conversation.references?.length)
    const briefing = workspaceSeed ? await getWorkspaceBriefing(conversation.workspaceId) : null
    const contextualPrompt = codexSeed
      ? codexContinuationPrompt(conversation, requestText)
      : branchSeed
        ? codexContinuationPrompt(conversation, requestText)
      : sideTaskParent
        ? sideTaskContinuationPrompt(sideTaskParent, requestText)
      : referenceSeed
        ? referencedConversationsPrompt(conversation.references || [], requestText)
        : briefing
          ? workspaceContinuationPrompt(briefing, conversation.references || [], requestText)
          : requestText
    let turnText = withFilePrompt(contextualPrompt, attachments)
    const now = new Date().toISOString()
    const workspace = workspaceForConversation(conversation)
    const changeBaseline = await captureWorkspaceTree(workspace.path).catch(() => null)
    if (changeBaseline) startingTurnBaselines.set(conversationId, changeBaseline)
    const instructions = workspace.instructionsEnabled === false ? null : await readWorkspaceInstructions(workspace)
    const turnInstructions = [instructions?.content, collaborationServer ? collaborationInstructions() : ''].filter(Boolean).join('\n\n')
    seedConversationContext(
      conversation,
      models.find((model) => model.name === effectiveExecution.model),
      [
        ...attachments.map((attachment) => attachment.name),
        ...(instructions?.content.trim() ? [instructions.path] : []),
      ],
      new Date(now),
    )
    if (queuedMessage) {
      pendingUserMessageId = queuedMessage.id
      queuedMessage.status = 'completed'
      queuedMessage.text = prompt
      if (attachments.length > 0) queuedMessage.attachments = attachments
    } else {
      const userMessage: ChatMessage = {
        id: crypto.randomUUID(),
        role: 'user',
        text: prompt,
        createdAt: now,
        status: 'completed',
        tools: [],
        ...(attachments.length ? { attachments } : {}),
      }
      pendingUserMessageId = userMessage.id
      conversation.messages.push(userMessage)
    }
    const assistantMessage: ChatMessage = {
      id: crypto.randomUUID(),
      role: 'assistant',
      text: '',
      createdAt: now,
      status: 'streaming',
      tools: [],
      steps: [],
      model: effectiveExecution.model,
    }
    assistantMessageId = assistantMessage.id
    conversation.messages.push(assistantMessage)
    const titleSource = prompt || `文件附件 × ${attachments.length}`
    if (conversation.title === 'New conversation') {
      conversation.title = titleSource.length > 42 ? `${titleSource.slice(0, 42)}…` : titleSource
    }
    conversation.updatedAt = now
    const turnCheckpoint = await createTaskCheckpoint(conversation, {
      messageId: assistantMessage.id,
      kind: 'turn_started',
      label: `开始 · ${titleSource.slice(0, 80)}`,
      status: 'running',
      workspaceTree: changeBaseline,
      runtimeId: conversation.runtimeId,
    })
    turnCheckpointId = turnCheckpoint.id
    await persistConversationSnapshot(conversation)
    await store.save()
    await broadcast()

    let historyReseeded = false
    const { turnId, notifications, current: acceptedProcess, threadId } = await withActiveRunRetry(async () => {
      if (current) {
        await stopProcessInstance(current)
        current = null
      }
      const bound = await bindConversation(conversation, freshRuntime, effectiveExecution)
      current = bound.current
      const priorMessages = conversation.messages.filter((message) => message.id !== pendingUserMessageId && message.id !== assistantMessageId)
      if (bound.restartedRuntime && priorMessages.length > 0 && !codexSeed && !branchSeed && !sideTaskParent) {
        const historyPrompt = codexContinuationPrompt({ ...conversation, messages: priorMessages }, requestText)
        turnText = withFilePrompt(workspaceSeed && briefing
          ? workspaceContinuationPrompt(briefing, conversation.references || [], historyPrompt)
          : referenceSeed
            ? referencedConversationsPrompt(conversation.references || [], historyPrompt)
            : historyPrompt, attachments)
        historyReseeded = true
      }
      if (effectiveExecution.scheduledRunId) await assertScheduledRunActive(effectiveExecution.scheduledRunId)
      const result = await current.request('turn/start', turnParams(bound.threadId, turnText, {
        model: effectiveExecution.model,
        permissionMode: effectiveExecution.permissionMode,
        reasoningEffort: models.find((model) => model.name === effectiveExecution.model)?.reasoningEfforts.includes(effectiveExecution.reasoningEffort || '')
          ? effectiveExecution.reasoningEffort
          : undefined,
        workspaceInstructions: turnInstructions,
        developerInstructions: effectiveExecution.scheduledRunId ? undefined : automationInstructions(),
      }))
      const id = (result.turn as { id?: string })?.id
      if (!id) throw new Error('Astra did not return a task ID.')
      return { ...bound, turnId: id }
    })

    activeTurns.set(conversationId, {
      conversationId,
      workspaceId: conversation.workspaceId,
      threadId,
      turnId,
      process: acceptedProcess,
      lastActivityAt: Date.now(),
      quiet: false,
      collaborationTaskId: queuedMessage?.collaborationTaskId,
      changeBaseline: changeBaseline || undefined,
      checkpointId: turnCheckpointId,
      scheduledTaskId: effectiveExecution.scheduledTaskId,
      scheduledRunId: effectiveExecution.scheduledRunId,
    })
    const runningCheckpoint = conversation.checkpoints?.find((item) => item.id === turnCheckpointId)
    if (runningCheckpoint) runningCheckpoint.runtimeId = conversation.runtimeId
    if (codexSeed || branchSeed || sideTaskParent || historyReseeded) {
      conversation.contextSeeded = true
    }
    if (workspaceSeed) {
      conversation.workspaceContextSeeded = true
      if (conversation.references?.length) conversation.referencesSeeded = true
    }
    if (referenceSeed) conversation.referencesSeeded = true
    if (codexSeed || branchSeed || sideTaskParent || historyReseeded || workspaceSeed || referenceSeed) await store.save()
    startingTurns.delete(conversationId)
    setRunning()
    notifications.activate(turnId)
    void broadcast()
  } catch (error) {
    startingTurns.delete(conversationId)
    await failTurn(conversationId, describeTurnError(error), assistantMessageId)
    await finishCollaborationTask(queuedMessage?.collaborationTaskId, 'failed', undefined, describeTurnError(error))
    if (current) await stopProcessInstance(current)
    throw error
  } finally {
    startingTurns.delete(conversationId)
    startingTurnBaselines.delete(conversationId)
  }
}

async function compactConversation(id: string): Promise<void> {
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === id)
  if (!conversation) throw new Error('Conversation not found.')
  if (activeTurns.has(id) || startingTurns.has(id)) throw new Error('请先停止运行中的任务，再手动压缩上下文。')
  if (conversation.source === 'codex' && !conversation.runtimeId) throw new Error('Codex 导入会话需要先接续一次，才能手动压缩。')
  if (conversation.resumeUnavailable) throw new Error('这个历史会话只读，无法手动压缩。')
  if (conversation.messages.length === 0) throw new Error('空会话没有可压缩的上下文。')
  const workspace = workspaceForConversation(conversation)
  const saved = await runCli(executable, ['session', 'save-continuation', conversation.runtimeId || conversation.id], workspace.path, 120_000)
  parseSavedContinuation(saved.stdout, conversation.runtimeId || conversation.id)
  const now = new Date().toISOString()
  const existing = conversation.context
  conversation.context = {
    contextWindow: existing?.contextWindow || 0,
    effectiveInputLimit: existing?.effectiveInputLimit || 0,
    includedFiles: [],
    compressionTriggered: true,
    lastCompactedAt: now,
    updatedAt: now,
  }
  conversation.messages.push({
    id: crypto.randomUUID(),
    role: 'system',
    text: '上下文已手动压缩。较早细节保留在压缩续接中，后续请求将使用压缩后的当前上下文。',
    createdAt: now,
    status: 'completed',
    tools: [],
  })
  conversation.updatedAt = now
  await persistConversationSnapshot(conversation)
  await store.save()
  await broadcast()
}

async function drainQueuedMessages(conversationId: string): Promise<void> {
  if (pausingForQuit || activeTurns.has(conversationId) || startingTurns.has(conversationId) || queuedTurnDrains.has(conversationId)) return
  const conversation = store.getCurrent().conversations.find((item) => item.id === conversationId)
  const queued = conversation?.messages.find((message) => message.role === 'user' && message.status === 'queued')
  if (!conversation || !queued) return
  queuedTurnDrains.add(conversationId)
  try {
    await startTurn(conversation, queued.text, queued.attachments || [], queued.id)
  } catch (error) {
    await store.save()
    await broadcast()
    throw error
  } finally {
    queuedTurnDrains.delete(conversationId)
  }
}

async function sendMessage(text: string, files: FileAttachmentInput[] = []): Promise<void> {
  const prompt = text.trim()
  if (!prompt && files.length === 0) throw new Error('Enter a message or attach a file first.')
  let conversation = activeConversation()
  if (!conversation || (conversation.source !== 'codex' && conversation.resumeUnavailable)) conversation = await createConversation()
  if (conversation.source === 'codex' && conversation.resumeUnavailable) {
    throw new Error('此 Codex 会话仅可查看。可重新导入该工作区后续聊。')
  }
  const attachments = await saveFileAttachments(files)
  const shouldQueue = activeTurns.has(conversation.id)
    || startingTurns.has(conversation.id)
    || conversation.messages.some((message) => message.role === 'user' && message.status === 'queued')
  if (shouldQueue) {
    const now = new Date().toISOString()
    conversation.messages.push({
      id: crypto.randomUUID(),
      role: 'user',
      text: prompt,
      createdAt: now,
      status: 'queued',
      tools: [],
      ...(attachments.length ? { attachments } : {}),
    })
    const titleSource = prompt || `文件附件 × ${attachments.length}`
    if (conversation.title === 'New conversation') {
      conversation.title = titleSource.length > 42 ? `${titleSource.slice(0, 42)}…` : titleSource
    }
    conversation.updatedAt = now
    await persistConversationSnapshot(conversation)
    await store.save()
    await broadcast()
    return
  }
  await startTurn(conversation, prompt, attachments)
}

async function updateQueuedMessage(conversationId: string, messageId: string, text: string): Promise<void> {
  const prompt = text.trim()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  const message = conversation?.messages.find((item) => item.id === messageId && item.role === 'user' && item.status === 'queued')
  if (!conversation || !message) throw new Error('Queued message not found.')
  if (!prompt && !(message.attachments?.length)) throw new Error('插话内容不能为空。')
  message.text = prompt
  conversation.updatedAt = new Date().toISOString()
  await persistConversationSnapshot(conversation)
  await store.save()
  await broadcast()
}

async function cancelQueuedMessage(conversationId: string, messageId: string): Promise<void> {
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  const message = conversation?.messages.find((item) => item.id === messageId && item.role === 'user' && item.status === 'queued')
  if (!conversation || !message) return
  conversation.messages = conversation.messages.filter((item) => item.id !== messageId)
  const referenced = new Set(data.conversations.flatMap((item) => (
    item.messages.flatMap((entry) => entry.attachments?.map((attachment) => attachment.path) || [])
  )))
  for (const attachment of message.attachments || []) {
    if (referenced.has(attachment.path) || !isAttachmentPath(attachment.path)) continue
    await unlink(attachment.path).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
    })
  }
  await persistConversationSnapshot(conversation)
  await store.save()
  await finishCollaborationTask(message.collaborationTaskId, 'interrupted', undefined, '排队中的协作任务已取消。')
  await broadcast()
}

function normalizeMetadataPatch(input: ConversationMetadataPatch): ConversationMetadataPatch {
  const patch: ConversationMetadataPatch = {}
  if (input.title !== undefined) {
    const title = input.title.trim()
    if (!title) throw new Error('会话名称不能为空。')
    if (title.length > 120) throw new Error('会话名称不能超过 120 个字符。')
    patch.title = title
  }
  for (const key of ['pinnedGlobal', 'pinnedWorkspace', 'unread'] as const) {
    if (input[key] !== undefined) {
      if (typeof input[key] !== 'boolean') throw new Error('会话状态无效。')
      patch[key] = input[key]
    }
  }
  if (input.groupName !== undefined) {
    const groupName = input.groupName?.trim() || ''
    if (groupName.length > 40) throw new Error('分组名称不能超过 40 个字符。')
    patch.groupName = groupName || null
  }
  if (input.archivedAt !== undefined) {
    if (input.archivedAt === null) patch.archivedAt = null
    else {
      const date = new Date(input.archivedAt)
      if (Number.isNaN(date.getTime())) throw new Error('归档时间无效。')
      patch.archivedAt = date.toISOString()
    }
  }
  return patch
}

async function updateConversationMetadata(ids: string[], input: ConversationMetadataPatch): Promise<void> {
  const uniqueIds = [...new Set(ids)]
  if (uniqueIds.length === 0) throw new Error('请选择至少一个会话。')
  const patch = normalizeMetadataPatch(input)
  await hydrateConversations()
  const data = await store.load()
  const targets = uniqueIds.map((id) => data.conversations.find((conversation) => conversation.id === id))
  if (targets.some((conversation) => !conversation)) throw new Error('部分会话不存在。')
  if (patch.archivedAt && targets.some((conversation) => conversation && (activeTurns.has(conversation.id) || startingTurns.has(conversation.id)))) {
    throw new Error('请先停止运行中的任务，再归档会话。')
  }
  const interruptedTaskIds: string[] = []
  for (const conversation of targets) {
    if (!conversation) continue
    if (patch.archivedAt) {
      for (const message of conversation.messages) {
        if (message.status !== 'queued' || !message.collaborationTaskId) continue
        message.status = 'interrupted'
        interruptedTaskIds.push(message.collaborationTaskId)
      }
    }
    if (patch.title !== undefined) {
      conversation.title = patch.title
      conversation.titleOverride = patch.title
    }
    if (patch.pinnedGlobal !== undefined) conversation.pinnedGlobal = patch.pinnedGlobal
    if (patch.pinnedWorkspace !== undefined) conversation.pinnedWorkspace = patch.pinnedWorkspace
    if (patch.unread !== undefined) conversation.unread = patch.unread
    if (patch.groupName !== undefined) {
      if (patch.groupName) conversation.groupName = patch.groupName
      else delete conversation.groupName
    }
    if (patch.archivedAt !== undefined) {
      if (patch.archivedAt) conversation.archivedAt = patch.archivedAt
      else delete conversation.archivedAt
    }
  }
  if (patch.title !== undefined || patch.archivedAt) {
    for (const conversation of targets) {
      if (conversation) await persistConversationSnapshot(conversation)
    }
  }
  for (const taskId of interruptedTaskIds) {
    await finishCollaborationTask(taskId, 'interrupted', undefined, '目标对话已归档。')
  }
  const active = data.conversations.find((conversation) => conversation.id === data.settings.activeConversationId)
  if (!active || active.archivedAt) {
    data.settings.activeConversationId = data.conversations.find((conversation) => (
      conversation.workspaceId === data.settings.activeWorkspaceId && !conversation.archivedAt
    ))?.id || null
  }
  await store.save()
  await broadcast()
}

async function removeSubagentsForParents(parentIds: ReadonlySet<string>): Promise<void> {
  const data = store.getCurrent()
  const removed = data.subagents.filter((item) => item.parentId && parentIds.has(item.parentId))
  if (removed.length === 0) return
  data.subagents = data.subagents.filter((item) => !removed.includes(item))
  for (const subagent of removed) {
    hydratedAstraConversations.delete(subagent.id)
    if (!subagent.sourcePath || !isAstraConversationPath(subagent.sourcePath)) continue
    await unlink(subagent.sourcePath).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
    })
  }
}

async function deleteConversations(ids: string[]): Promise<void> {
  const uniqueIds = [...new Set(ids)]
  if (uniqueIds.length === 0) throw new Error('请选择至少一个会话。')
  if (uniqueIds.some((id) => activeTurns.has(id) || startingTurns.has(id))) {
    throw new Error('请先停止运行中的任务，再永久删除会话。')
  }
  await hydrateConversations()
  const data = await store.load()
  const idSet = new Set(uniqueIds)
  const targets = data.conversations.filter((conversation) => idSet.has(conversation.id))
  if (targets.length === 0) return
  await removeSubagentsForParents(idSet)
  data.deletedConversationIds = [...new Set([...data.deletedConversationIds, ...targets.map((conversation) => conversation.id)])]
  data.conversations = data.conversations.filter((conversation) => !idSet.has(conversation.id))
  data.collaborationTasks = data.collaborationTasks.filter((task) => !idSet.has(task.originConversationId) && !idSet.has(task.targetConversationId))
  for (const id of uniqueIds) {
    workspaceMemories().deleteConversation(id)
    hydratedCodexConversations.delete(id)
    hydratedAstraConversations.delete(id)
    clearApprovals(id)
    notificationCenter.markConversationRead(id)
  }
  if (idSet.has(data.settings.activeConversationId || '')) {
    data.settings.activeConversationId = data.conversations.find((conversation) => (
      conversation.workspaceId === data.settings.activeWorkspaceId && !conversation.archivedAt
    ))?.id || null
  }
  const snapshotPaths = new Set(targets.flatMap((conversation) => [conversation.sourcePath, conversation.astraSnapshotPath].filter((value): value is string => Boolean(value))))
  for (const snapshotPath of snapshotPaths) {
    if (!isAstraConversationPath(snapshotPath) && !isCodexImportConversationPath(snapshotPath)) continue
    await unlink(snapshotPath).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
    })
  }
  await Promise.all(targets.flatMap((conversation) => conversation.checkpoints || []).map((checkpoint) => removeTaskCheckpointData(checkpoint)))
  const referencedAttachments = new Set(data.conversations.flatMap((conversation) => (
    conversation.messages.flatMap((message) => message.attachments?.map((attachment) => attachment.path) || [])
  )))
  const attachmentPaths = new Set(targets.flatMap((conversation) => (
    conversation.messages.flatMap((message) => message.attachments?.map((attachment) => attachment.path) || [])
  )))
  for (const attachmentPath of attachmentPaths) {
    if (referencedAttachments.has(attachmentPath) || !isAttachmentPath(attachmentPath)) continue
    await unlink(attachmentPath).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
    })
  }
  await store.save()
  await broadcast()
}

async function startSideTask(id: string): Promise<Conversation> {
  await hydrateConversations()
  const data = await store.load()
  const parent = data.conversations.find((conversation) => conversation.id === id)
  if (!parent) throw new Error('Conversation not found.')
  const workspace = workspaceForConversation(parent)
  const current = await startProcess(workspace)
  let threadId = ''
  try {
    const result = await startThread(current, workspace)
    threadId = (result.thread as { id?: string })?.id || ''
    if (!threadId) throw new Error('Astra did not return a session ID.')
  } finally {
    await stopProcessInstance(current)
  }
  const now = new Date().toISOString()
  const title = `侧边任务 · ${parent.title.length > 36 ? `${parent.title.slice(0, 36)}…` : parent.title}`
  const conversation: Conversation = {
    id: threadId,
    workspaceId: parent.workspaceId,
    title,
    model: data.settings.model,
    messages: [],
    createdAt: now,
    updatedAt: now,
    source: 'astra',
    resumeUnavailable: false,
    sideTask: true,
    parentId: parent.id,
    contextSeeded: false,
  }
  data.conversations.unshift(conversation)
  data.settings.activeWorkspaceId = parent.workspaceId
  data.settings.activeConversationId = threadId
  await store.save()
  await broadcast()
  return conversation
}

async function createMessageBranch(
  conversationId: string,
  messageId: string,
  action: BranchAction,
  promptOverride?: string,
  messageSnapshot?: ChatMessage,
): Promise<{ conversation: Conversation; prompt?: string; attachments: FileAttachment[] }> {
  await hydrateConversations()
  const data = await store.load()
  const parent = data.conversations.find((conversation) => conversation.id === conversationId)
  if (!parent) throw new Error('Conversation not found.')
  const plan = action === 'branch'
    ? planConversationBranch(parent, messageId, action)
    : action === 'checkpoint'
      ? planConversationCheckpoint(parent, messageId)
      : planConversationBranch(parent, messageId, action, promptOverride || '')
  if (messageSnapshot) {
    const index = plan.messages.findIndex((message) => message.id === messageId)
    if (index >= 0) plan.messages[index] = structuredClone(messageSnapshot)
  }
  const workspace = workspaceForConversation(parent)
  const id = await startNativeThreadId(workspace)
  const now = new Date().toISOString()
  const conversation: Conversation = {
    id,
    workspaceId: parent.workspaceId,
    title: branchTitle(parent.title, plan),
    model: data.settings.model,
    messages: plan.messages,
    createdAt: now,
    updatedAt: now,
    source: 'astra',
    resumeUnavailable: false,
    sideTask: true,
    parentId: parent.id,
    contextSeeded: false,
    branchSeed: plan.messages.length > 0,
    branchPointId: messageId,
  }
  data.conversations.unshift(conversation)
  data.settings.activeWorkspaceId = parent.workspaceId
  data.settings.activeConversationId = id
  await persistConversationSnapshot(conversation)
  await store.save()
  await broadcast()
  return { conversation, prompt: plan.prompt, attachments: plan.attachments || [] }
}

async function branchFromMessage(conversationId: string, messageId: string): Promise<Conversation> {
  const { conversation } = await createMessageBranch(conversationId, messageId, 'branch')
  return conversation
}

async function createManualTaskCheckpoint(conversationId: string, label?: string): Promise<TaskCheckpoint> {
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  if (!conversation) throw new Error('当前对话不存在。')
  if (activeTurns.has(conversationId) || startingTurns.has(conversationId)) throw new Error('请先停止当前任务，再保存检查点。')
  const message = [...conversation.messages].reverse().find((item) => item.role === 'assistant' || item.role === 'user')
  if (!message) throw new Error('空会话没有可保存的检查点。')
  const tree = await captureWorkspaceTree(workspaceForConversation(conversation).path).catch(() => null)
  const checkpoint = await createTaskCheckpoint(conversation, {
    messageId: message.id,
    kind: 'manual',
    label: label?.trim().slice(0, 80) || `手动检查点 · ${new Date().toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })}`,
    status: 'completed',
    workspaceTree: tree,
    runtimeId: conversation.runtimeId,
  })
  await persistCheckpointState(conversation)
  return checkpoint
}

async function branchFromTaskCheckpoint(conversationId: string, checkpointId: string): Promise<Conversation> {
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  const checkpoint = conversation?.checkpoints?.find((item) => item.id === checkpointId)
  if (!conversation || !checkpoint) throw new Error('没有找到这个检查点。')
  await checkpointHistory(conversation, checkpoint)
  const messageSnapshot = await readTaskCheckpointMessage(checkpoint)
  const { conversation: branch } = await createMessageBranch(conversationId, checkpoint.messageId, 'branch', undefined, messageSnapshot || undefined)
  checkpoint.branchConversationId = branch.id
  checkpoint.updatedAt = new Date().toISOString()
  await persistCheckpointState(conversation)
  return branch
}

async function resumeTaskCheckpoint(
  conversationId: string,
  checkpointId: string,
  options: { restoreFiles?: boolean; confirmRestore?: boolean } = {},
): Promise<Conversation> {
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  const checkpoint = conversation?.checkpoints?.find((item) => item.id === checkpointId)
  if (!conversation || !checkpoint) throw new Error('没有找到这个检查点。')
  if (activeTurns.has(conversationId) || startingTurns.has(conversationId)) throw new Error('请先停止当前任务，再从检查点继续。')
  await checkpointHistory(conversation, checkpoint)
  const canContinueInPlace = !conversation.resumeUnavailable
    && isLatestConversationCheckpoint(conversation, checkpointId)
    && checkpoint.messageCount === conversation.messages.length
  let lockedWorkspaceId = ''
  if (options.restoreFiles) {
    const workspace = workspaceForConversation(conversation)
    const workspaceBusy = [...activeTurns.values()].some((turn) => turn.workspaceId === workspace.id)
      || [...startingTurns].some((id) => store.getCurrent().conversations.find((item) => item.id === id)?.workspaceId === workspace.id)
    if (workspaceBusy) throw new Error('工作区中还有任务正在运行，请完成或停止后再恢复检查点。')
    workspaceRestoreLocks.set(workspace.id, conversationId)
    lockedWorkspaceId = workspace.id
  }
  try {
    let target = conversation
    if (!canContinueInPlace) target = await branchFromTaskCheckpoint(conversationId, checkpointId)
    if (options.restoreFiles) {
      await restoreWorkspaceCheckpoint(workspaceForConversation(conversation).path, checkpoint, options.confirmRestore)
    }
    checkpoint.resumedAt = new Date().toISOString()
    checkpoint.updatedAt = checkpoint.resumedAt
    await persistCheckpointState(conversation)
    await startTurn(target, checkpointContinuationPrompt(checkpoint), [], undefined, false, true)
    return target
  } finally {
    if (lockedWorkspaceId && workspaceRestoreLocks.get(lockedWorkspaceId) === conversationId) {
      workspaceRestoreLocks.delete(lockedWorkspaceId)
    }
  }
}

async function resendMessage(conversationId: string, messageId: string, text: string): Promise<void> {
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  if (!conversation) throw new Error('Conversation not found.')
  if (activeTurns.has(conversationId) || startingTurns.has(conversationId)) {
    throw new Error('请先停止当前任务，再编辑并重发消息。')
  }
  const plan = planConversationBranch(conversation, messageId, 'resend', text)
  const { prompt, attachments } = applyConversationResend(conversation, plan)
  if (!prompt && attachments.length === 0) throw new Error('Resent message cannot be empty.')
  await persistConversationSnapshot(conversation)
  await store.save()
  await broadcast()
  await startTurn(conversation, prompt || '', attachments, undefined, true)
}

async function regenerateMessage(conversationId: string, messageId: string): Promise<void> {
  const { conversation, prompt, attachments } = await createMessageBranch(conversationId, messageId, 'regenerate')
  if (!prompt && attachments.length === 0) throw new Error('Original message cannot be empty.')
  await startTurn(conversation, prompt || '', attachments)
}

async function exportConversation(conversationId: string, format: ConversationExportFormat): Promise<string | null> {
  if (format !== 'markdown' && format !== 'json') throw new Error('Unsupported export format.')
  await hydrateConversations()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  if (!conversation) throw new Error('Conversation not found.')
  const content = format === 'markdown'
    ? conversationToMarkdown(conversation)
    : conversationToJson(conversation)
  const result = await dialog.showSaveDialog(window!, {
    title: format === 'markdown' ? '导出会话 Markdown' : '导出会话 JSON',
    buttonLabel: '导出',
    defaultPath: path.join(app.getPath('downloads'), conversationExportFileName(conversation, format)),
    filters: format === 'markdown'
      ? [{ name: 'Markdown', extensions: ['markdown', 'md'] }]
      : [{ name: 'JSON', extensions: ['json'] }],
  })
  if (result.canceled || !result.filePath) return null
  await mkdir(path.dirname(result.filePath), { recursive: true })
  await writeFile(result.filePath, content, 'utf8')
  return result.filePath
}

async function openExternalUrl(value: string): Promise<void> {
  let url: URL
  try {
    url = new URL(value)
  } catch {
    throw new Error('链接格式不正确。')
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') throw new Error('只支持 HTTP 和 HTTPS 链接。')
  await shell.openExternal(url.href)
}

async function getCapabilityCenter(): Promise<CapabilityCenterSnapshot> {
  const data = await store.load()
  const operationLogs = await capabilityEventStore().list()
  const center = await readCapabilityCenter(executable, activeWorkspace().path, [...data.conversations, ...data.subagents], operationLogs, codexImportRoot())
  return { ...center, collaborationService: { ...collaborationServiceStatus } }
}

async function activateMainWindow(): Promise<void> {
  if (!window || window.isDestroyed()) await createWindow()
  if (!window) return
  if (window.isMinimized()) window.restore()
  window.show()
  window.focus()
}

async function revealNotification(target: NotificationTarget): Promise<void> {
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === target.conversationId)
  if (!conversation && !target.scheduledTaskId) throw new Error('通知对应的会话已不存在。')
  if (conversation) {
    data.settings.activeWorkspaceId = conversation.workspaceId
    data.settings.activeConversationId = conversation.id
    conversation.unread = false
    await store.save()
  }
  await activateMainWindow()
  await broadcast()
  window?.webContents.send('astra:notificationNavigate', target)
}

async function toggleNotificationDoNotDisturb(): Promise<void> {
  const data = await store.load()
  data.settings.notificationDoNotDisturb = data.settings.notificationDoNotDisturb !== true
  notificationCenter.setPreferences(data.settings)
  await store.save()
  await broadcast()
}

async function settleWorkProcess(record: WorkRecord, code: number | null, signal: NodeJS.Signals | null, stderr: string): Promise<WorkRecord | null> {
  workProcesses.delete(record.id)
  const data = await store.load()
  const existing = data.works.find((item) => item.id === record.id)
  if (!existing) return null
  const failed = code !== 0
  const work: WorkRecord = {
    ...existing,
    activity: 'idle',
    status: failed ? 'failed' : existing.status === 'running' ? 'blocked' : existing.status,
    error: failed ? stderr.trim() || `Astra Work 进程退出（${code ?? signal ?? 'unknown'}）。` : undefined,
    updatedAt: new Date().toISOString(),
  }
  data.works = data.works.map((item) => item.id === record.id ? work : item)
  await store.save()
  await broadcast()
  if (!failed) await refreshWork(record.id).catch(() => undefined)
  return work
}

function trackWorkProcess(work: WorkRecord, process: ChildProcessWithoutNullStreams): void {
  if (process.exitCode !== null || process.signalCode !== null) return
  workProcesses.set(work.id, process)
  process.once('exit', () => {
    if (workProcesses.get(work.id) === process) workProcesses.delete(work.id)
  })
}

async function startWork(input: WorkStartInput): Promise<WorkRecord> {
  const data = await store.load()
  const workspace = input.workspaceId
    ? data.workspaces.find((item) => item.id === input.workspaceId)
    : activeWorkspace()
  if (!workspace) throw new Error('工作区不存在。')
  const operationKey = `start:${workspace.id}`
  if (workOperations.has(operationKey)) throw new Error('这个工作区正在创建 Work。')
  workOperations.add(operationKey)
  try {
    const launched = await launchAstraWorkStart(executable, workspace.path, input, workspace.id, {
      onExit: (record, code, signal, stderr) => { void settleWorkProcess(record, code, signal, stderr) },
    })
    trackWorkProcess(launched.record, launched.process)
    data.works = [launched.record, ...data.works.filter((item) => item.id !== launched.record.id)]
    await store.save()
    const record = launched.process.exitCode !== null || launched.process.signalCode !== null
      ? await settleWorkProcess(launched.record, launched.process.exitCode, launched.process.signalCode, launched.stderr()) || launched.record
      : launched.record
    await broadcast()
    return record
  } finally {
    workOperations.delete(operationKey)
  }
}

async function refreshWork(id: string): Promise<WorkRecord> {
  const data = await store.load()
  const existing = data.works.find((item) => item.id === id)
  if (!existing) throw new Error('没有找到这个 Work。')
  const workspace = data.workspaces.find((item) => item.id === existing.workspaceId)
  if (!workspace) throw new Error('工作区不存在。')
  const operationKey = `work:${id}`
  if (workOperations.has(operationKey)) throw new Error('这个 Work 正在更新。')
  workOperations.add(operationKey)
  try {
    const observed = { ...existing, activity: workProcesses.has(id) ? 'working' as const : 'idle' as const }
    const work = await showAstraWork(executable, workspace.path, id, workspace.id, observed)
    data.works = data.works.map((item) => item.id === id ? work : item)
    await store.save()
    await broadcast()
    return work
  } finally {
    workOperations.delete(operationKey)
  }
}

async function continueWork(input: WorkContinueInput): Promise<WorkRecord> {
  const data = await store.load()
  const existing = data.works.find((item) => item.id === input.id)
  if (!existing) throw new Error('没有找到这个 Work。')
  const workspace = data.workspaces.find((item) => item.id === existing.workspaceId)
  if (!workspace) throw new Error('工作区不存在。')
  if (workProcesses.has(input.id)) throw new Error('这个 Work 正在运行，请等待当前轮次结束。')
  const operationKey = `work:${input.id}`
  if (workOperations.has(operationKey)) throw new Error('这个 Work 正在更新。')
  workOperations.add(operationKey)
  try {
    const launched = await launchAstraWorkContinue(executable, workspace.path, existing, input.message, {
      onExit: (record, code, signal, stderr) => { void settleWorkProcess(record, code, signal, stderr) },
    })
    trackWorkProcess(launched.record, launched.process)
    data.works = data.works.map((item) => item.id === input.id ? launched.record : item)
    await store.save()
    const record = launched.process.exitCode !== null || launched.process.signalCode !== null
      ? await settleWorkProcess(launched.record, launched.process.exitCode, launched.process.signalCode, launched.stderr()) || launched.record
      : launched.record
    await broadcast()
    return record
  } finally {
    workOperations.delete(operationKey)
  }
}

function registerIpc(): void {
  const browser = () => {
    if (!browserManager) throw new Error('桌面窗口尚未就绪。')
    return browserManager
  }
  const browserApi: DesktopApi['browser'] = {
    open: (url) => browser().open(url),
    close: () => browser().close(),
    navigate: (url) => browser().navigate(url),
    back: () => browser().back(),
    forward: () => browser().forward(),
    reload: () => browser().reload(),
    stop: () => browser().stop(),
    resize: (bounds) => browser().resize(bounds),
  }
  const api: DesktopApi = {
    getSnapshot: snapshot,
    requestDocumentsAccess,
    openFileAccessSettings: async () => {
      if (process.platform === 'darwin') await openFilesAndFoldersSettings((url) => shell.openExternal(url))
    },
    dismissFileAccessGuide,
    startVoiceInput: (locale) => {
      if (!voiceInputService) throw new Error('语音输入服务尚未就绪。')
      return voiceInputService.start(locale)
    },
    stopVoiceInput: () => {
      if (!voiceInputService) throw new Error('语音输入服务尚未就绪。')
      return voiceInputService.stop()
    },
    cancelVoiceInput: async () => {
      await voiceInputService?.cancel()
    },
    getVoiceInputState: async () => voiceInputService?.snapshot() || { status: 'idle', locale: 'zh-CN', elapsedMs: 0 },
    checkVoicePermissions: async () => {
      if (!voiceInputService) throw new Error('语音输入服务尚未就绪。')
      return voiceInputService.checkPermissions()
    },
    requestVoicePermissions: async () => {
      if (!voiceInputService) throw new Error('语音输入服务尚未就绪。')
      return voiceInputService.requestPermissions()
    },
    openVoicePrivacySettings: (section) => openVoicePrivacySettings(section, (url) => shell.openExternal(url)),
    checkForUpdates: () => requireUpdateService().check(),
    downloadUpdate: () => requireUpdateService().download(),
    installUpdate: async () => {
      if (runningTaskCount() > 0) throw new Error('请等待当前任务完成后再安装更新。')
      const service = requireUpdateService()
      const installation = service.installation()
      if (!installation) throw new Error('更新尚未下载完成。')
      const mainDirectory = path.dirname(fileURLToPath(import.meta.url))
      const helperPath = process.resourcesPath
        ? path.join(process.resourcesPath, 'app.asar.unpacked', 'out', 'main', 'update-restart.mjs')
        : path.join(mainDirectory, 'update-restart.mjs')
      await access(helperPath)
      const appPath = path.dirname(path.dirname(path.dirname(process.execPath)))
      const restart = spawn(process.execPath, [
        helperPath,
        appPath,
        String(process.pid),
        installation.version,
        installation.file,
        installation.sha512,
        ...process.argv.slice(1),
      ], {
        detached: true,
        stdio: 'ignore',
        env: { ...process.env, ELECTRON_RUN_AS_NODE: '1' },
      })
      await new Promise<void>((resolve, reject) => {
        restart.once('spawn', resolve)
        restart.once('error', reject)
      })
      restart.unref()
      service.markInstalling()
      app.quit()
    },
    chooseWorkspace: async () => {
      const result = await dialog.showOpenDialog(window!, {
        title: 'Choose an Astra project',
        properties: ['openDirectory', 'createDirectory'],
      })
      const selected = result.canceled ? null : result.filePaths[0]
      if (!selected) return null
      return addWorkspace(selected)
    },
    addWorkspace,
    createWorkspace: (name) => createWorkspace(name),
    updateWorkspace: async (id, input) => {
      const data = await store.load()
      const index = data.workspaces.findIndex((item) => item.id === id)
      if (index < 0) throw new Error('工作区不存在。')
      data.workspaces[index] = applyWorkspaceMetadata(data.workspaces[index], input)
      data.workspaces = orderWorkspaces(data.workspaces)
      await store.save()
      await broadcast()
      return data.workspaces.find((item) => item.id === id)!
    },
    getWorkspaceInstructions: async (id) => {
      const data = await store.load()
      const workspace = data.workspaces.find((item) => item.id === id)
      if (!workspace) throw new Error('工作区不存在。')
      return readWorkspaceInstructions(workspace)
    },
    saveWorkspaceInstructions: async (id, input) => {
      const data = await store.load()
      const index = data.workspaces.findIndex((item) => item.id === id)
      if (index < 0) throw new Error('工作区不存在。')
      const saved = await saveWorkspaceInstructions(data.workspaces[index], input)
      data.workspaces[index] = { ...data.workspaces[index], instructionsEnabled: saved.enabled }
      await store.save()
      await broadcast()
      return saved
    },
    archiveWorkspace: async (id) => {
      const data = await store.load()
      if (!data.workspaces.some((item) => item.id === id)) throw new Error('工作区不存在。')
      const ids = activeWorkspaceConversationIds(data.conversations, id)
      if (ids.length === 0) throw new Error('这个工作区没有可归档的会话。')
      await updateConversationMetadata(ids, { archivedAt: new Date().toISOString() })
      return ids.length
    },
    getExternalCapabilities: async () => getExternalCapabilities(activeWorkspace().path),
    getCapabilityCenter,
    retryCollaborationService,
    configureWechatMcp: async (token) => {
      try {
        const result = await configureWechatMcp(executable, activeWorkspace().path, app.getPath('userData'), String(token || ''))
        await capabilityEventStore().append({
          source: 'MCP · wechatide',
          action: '添加配置',
          status: 'success',
          detail: '微信开发者工具 Token 已保存到本机钥匙串，配置在新建对话加载。',
        })
        return result
      } catch (error) {
        await capabilityEventStore().append({
          source: 'MCP · wechatide',
          action: '添加配置',
          status: 'failed',
          detail: errorText(error),
        })
        throw error
      }
    },
    saveMcpServer: async (input) => {
      const workspace = activeWorkspace().path
      try {
        await saveMcpServerConfig(workspace, input)
        await capabilityEventStore().append({
          source: `MCP · ${input.name}`,
          action: '添加或更新配置',
          status: 'success',
          detail: `${input.scope === 'project' ? '项目级' : '用户级'}配置已保存。连接配置在新建对话加载。`,
        })
        return getCapabilityCenter()
      } catch (error) {
        await capabilityEventStore().append({
          source: `MCP · ${input.name}`,
          action: '添加或更新配置',
          status: 'failed',
          detail: errorText(error),
        })
        throw error
      }
    },
    configureMcpCredential: async (input) => {
      try {
        await configureMcpCredentialConfig(activeWorkspace().path, input)
        await capabilityEventStore().append({
          source: `MCP · ${input.name}`,
          action: '配置访问密钥',
          status: 'success',
          detail: '凭据已保存到当前用户可读的 MCP 配置，列表仅显示配置状态。',
        })
        return getCapabilityCenter()
      } catch (error) {
        await capabilityEventStore().append({ source: `MCP · ${input.name}`, action: '配置访问密钥', status: 'failed', detail: errorText(error) })
        throw error
      }
    },
    startMcpOAuth: async (input) => {
      if (oauthFlows.has(input.name)) throw new Error('此 MCP 已有等待中的 OAuth 授权。')
      const controller = new AbortController()
      oauthFlows.set(input.name, controller)
      try {
        const token = await authorizeMcpOAuth(input.oauth, {
          openExternal: (url) => shell.openExternal(url),
          signal: controller.signal,
        })
        await configureMcpCredentialConfig(activeWorkspace().path, {
          ...input,
          credential: { kind: 'auth_token', name: 'auth_token', value: token.accessToken },
        })
        await capabilityEventStore().append({
          source: `MCP · ${input.name}`,
          action: 'OAuth 授权',
          status: 'success',
          detail: `OAuth ${token.tokenType} 授权已完成并保存。`,
        })
        return getCapabilityCenter()
      } catch (error) {
        await capabilityEventStore().append({ source: `MCP · ${input.name}`, action: 'OAuth 授权', status: 'failed', detail: errorText(error) })
        throw error
      } finally {
        oauthFlows.delete(input.name)
      }
    },
    cancelMcpOAuth: async (name) => {
      oauthFlows.get(String(name))?.abort()
      oauthFlows.delete(String(name))
    },
    setMcpServerEnabled: async (name, scope, enabled) => {
      const workspace = activeWorkspace().path
      try {
        await setMcpServerEnabledConfig(workspace, String(name), scope, enabled)
        await capabilityEventStore().append({
          source: `MCP · ${name}`,
          action: enabled ? '启用' : '停用',
          status: 'success',
          detail: `${scope === 'project' ? '项目级' : '用户级'}连接器已${enabled ? '启用' : '停用'}，配置会在新建对话加载。`,
        })
        return getCapabilityCenter()
      } catch (error) {
        await capabilityEventStore().append({
          source: `MCP · ${name}`,
          action: enabled ? '启用' : '停用',
          status: 'failed',
          detail: errorText(error),
        })
        throw error
      }
    },
    testMcpServer: async (name, scope) => {
      const result = await testMcpServer(executable, activeWorkspace().path, String(name), scope === 'project' ? 'project' : 'user')
      await capabilityEventStore().append({
        source: `MCP · ${name}`,
        action: '测试并读取工具',
        status: result.ok ? 'success' : 'failed',
        detail: `${result.detail}${result.tools.length ? `\\n工具：${result.tools.map((tool) => tool.name).join(', ')}` : ''}`,
      })
      return result
    },
    removeMcpServer: async (name, scope) => {
      try {
        const result = await removeMcpServer(executable, activeWorkspace().path, String(name), scope === 'project' ? 'project' : 'user')
        await capabilityEventStore().append({
          source: `MCP · ${name}`,
          action: '移除配置',
          status: 'success',
          detail: `${scope === 'project' ? '项目级' : '用户级'}连接器已移除。`,
        })
        return result
      } catch (error) {
        await capabilityEventStore().append({
          source: `MCP · ${name}`,
          action: '移除配置',
          status: 'failed',
          detail: errorText(error),
        })
        throw error
      }
    },
    removeWorkspace: async (id) => {
      const data = await store.load()
      if (data.workspaces.length <= 1) throw new Error('Keep at least one project folder.')
      const workspaceBusy = [...activeTurns.values()].some((turn) => turn.workspaceId === id)
        || data.conversations.some((conversation) => conversation.workspaceId === id && startingTurns.has(conversation.id))
      if (workspaceBusy) throw new Error('Stop the tasks in this project before removing it.')
      data.workspaces = data.workspaces.filter((item) => item.id !== id)
      const removedConversationIds = data.conversations.filter((item) => item.workspaceId === id).map((item) => item.id)
      data.conversations = data.conversations.filter((item) => item.workspaceId !== id)
      data.works = data.works.filter((item) => item.workspaceId !== id)
      data.scheduledTasks = data.scheduledTasks.filter((item) => item.workspaceId !== id)
      data.scheduledRuns = data.scheduledRuns.filter((item) => item.workspaceId !== id)
      for (const conversationId of removedConversationIds) workspaceMemories().deleteConversation(conversationId)
      workspaceMemories().clearMemories(id)
      if (data.settings.activeWorkspaceId === id) {
        data.settings.activeWorkspaceId = data.workspaces[0].id
        const active = data.conversations.find((item) => item.workspaceId === data.workspaces[0].id && !item.archivedAt)
        data.settings.activeConversationId = active?.id || null
        if (active) active.unread = false
      }
      await store.save()
      await broadcast()
    },
    activateWorkspace: async (id) => {
      const data = await store.load()
      const workspace = data.workspaces.find((item) => item.id === id)
      if (!workspace) throw new Error('Project not found.')
      data.settings.activeWorkspaceId = id
      const active = data.conversations.find((item) => item.workspaceId === id && !item.archivedAt)
      data.settings.activeConversationId = active?.id || null
      if (active) {
        active.unread = false
        notificationCenter.markConversationRead(active.id)
      }
      await store.save()
      await broadcast()
    },
    updateSettings: async (input) => {
      const data = await store.load()
      if (input.reasoningEffort !== undefined && typeof input.reasoningEffort !== 'string') throw new Error('推理强度无效。')
      if (input.themePreset !== undefined && !isThemePreset(input.themePreset)) throw new Error('界面主题无效。')
      if (input.themeMode !== undefined && !isThemeMode(input.themeMode)) throw new Error('主题模式无效。')
      if (input.notificationsEnabled !== undefined && typeof input.notificationsEnabled !== 'boolean') throw new Error('通知设置无效。')
      if (input.notificationDoNotDisturb !== undefined && typeof input.notificationDoNotDisturb !== 'boolean') throw new Error('免打扰设置无效。')
      if (input.updateFeedUrl !== undefined) {
        if (typeof input.updateFeedUrl !== 'string') throw new Error('更新源地址无效。')
        input = { ...input, updateFeedUrl: normalizeUpdateFeedUrl(input.updateFeedUrl) }
      }
      const selectedModel = models.find((model) => model.name === (input.model || data.settings.model))
      if (input.reasoningEffort && !selectedModel?.reasoningEfforts.includes(input.reasoningEffort)) {
        throw new Error('当前模型未声明这个推理强度，已保持模型默认设置。')
      }
      data.settings = { ...data.settings, ...input }
      notificationCenter.setPreferences(data.settings)
      const conversation = activeConversation()
      if (conversation && (conversation.source !== 'codex' || conversation.runtimeId) && input.model) {
        conversation.model = input.model
        applyModelContextChange(conversation, models.find((model) => model.name === input.model))
      }
      await store.save()
      if (input.updateFeedUrl !== undefined) updateService?.reconfigure()
      await broadcast()
    },
    newConversation: createConversation,
    getWorkspaceBriefing,
    startWork,
    refreshWork,
    continueWork,
    createScheduledTask: async (input) => {
      const task = await requireScheduledTaskService().create(input)
      await broadcast()
      return task
    },
    updateScheduledTask: async (id, patch) => {
      const task = await requireScheduledTaskService().update(id, patch)
      await broadcast()
      return task
    },
    setScheduledTaskEnabled: async (id, enabled) => {
      const task = await requireScheduledTaskService().setEnabled(id, enabled)
      await broadcast()
      return task
    },
    deleteScheduledTask: async (id) => {
      await requireScheduledTaskService().delete(id)
      await broadcast()
    },
    runScheduledTaskNow: async (id) => {
      const run = await requireScheduledTaskService().runNow(id)
      await broadcast()
      return run
    },
    cancelScheduledRun,
    listWorkspaceMemories: async (workspaceId) => {
      const data = await store.load()
      const id = workspaceId || activeWorkspace().id
      if (!data.workspaces.some((workspace) => workspace.id === id)) throw new Error('工作区不存在。')
      return workspaceMemories().listMemories(id)
    },
    createWorkspaceMemory: async (workspaceId, kind, content) => {
      const data = await store.load()
      if (!data.workspaces.some((workspace) => workspace.id === workspaceId)) throw new Error('工作区不存在。')
      return workspaceMemories().createMemory(workspaceId, kind, content)
    },
    updateWorkspaceMemory: async (id, patch) => workspaceMemories().updateMemory(id, patch),
    confirmWorkspaceMemory: async (id) => workspaceMemories().confirmMemory(id),
    deleteWorkspaceMemory: async (id) => workspaceMemories().deleteMemory(id),
    clearWorkspaceMemories: async (workspaceId) => workspaceMemories().clearMemories(workspaceId),
    searchConversations,
    referenceConversations,
    attachConversationReferences,
    dispatchConversationInstruction,
    cancelCollaborationTask,
    retryCollaborationTask,
    continueCollaborationTask,
    importHistory,
    listAstraHistory,
    importCodex: (options) => withCodexImportMutation(() => importCodex(options)),
    resetCodexImport: () => withCodexImportMutation(resetCodexImport),
    detectCodex: async (options) => detectCodexResources((await store.load()).restrictWorkspaces, options?.includeArchived),
    openCodexImport: async () => {
      await shell.openPath(codexImportRoot())
    },
    selectConversation: async (id) => {
      const data = await store.load()
      const conversation = data.conversations.find((item) => item.id === id)
      if (!conversation) throw new Error('Conversation not found.')
      data.settings.activeWorkspaceId = conversation.workspaceId
      data.settings.activeConversationId = id
      conversation.unread = false
      notificationCenter.markConversationRead(id)
      await store.save()
      await broadcast()
    },
    openNotification: (id) => notificationCenter.open(String(id)),
    markAllNotificationsRead: async () => notificationCenter.clear(),
    updateConversationMetadata,
    deleteConversations,
    deleteConversation: (id) => deleteConversations([id]),
    startSideTask,
    compactConversation,
    createTaskCheckpoint: (conversationId, label) => createManualTaskCheckpoint(String(conversationId), label),
    resumeTaskCheckpoint: (conversationId, checkpointId, options) => resumeTaskCheckpoint(String(conversationId), String(checkpointId), options),
    branchFromTaskCheckpoint: (conversationId, checkpointId) => branchFromTaskCheckpoint(String(conversationId), String(checkpointId)),
    branchFromMessage,
    resendMessage,
    regenerateMessage,
    sendMessage,
    updateQueuedMessage,
    cancelQueuedMessage,
    flushQueuedMessages: (id) => drainQueuedMessages(String(id)),
    interrupt: async () => {
      const conversationId = store.getCurrent().settings.activeConversationId
      if (!conversationId) return
      await interruptConversation(conversationId)
    },
    respondApproval: async (id, decision) => {
      const entry = approvals.get(id)
      if (!entry) throw new Error('Approval not found.')
      if (entry.approval.scheduledRunId && decision === 'always') throw new Error('定时任务只允许单次批准或拒绝。')
      if (entry.approval.scheduledRunId) {
        await scheduledTaskService?.clearApproval(id, decision === 'allow_once' ? 'allowed_once' : 'denied')
      }
      await entry.process.request('approval/respond', { approvalId: id, decision })
      approvals.delete(id)
      notificationCenter.dismiss(`approval:${id}`)
      void broadcast()
    },
    getAutomationState: async () => currentAutomationState(),
    takeoverAutomation: async () => requireDesktopDriver().takeover(),
    resumeAutomation: async () => requireDesktopDriver().resume(),
    stopAutomation: async () => requireDesktopDriver().stop(),
    refreshAuth: async () => {
      auth = await readAuth(executable)
      await broadcast()
      return auth
    },
    openWorkspace: async (id) => {
      const data = await store.load()
      const selected = id
        ? data.workspaces.find((item) => item.id === id)
        : data.workspaces.find((item) => item.id === data.settings.activeWorkspaceId) || data.workspaces[0]
      if (!selected) throw new Error('工作区不存在。')
      if (selected.available === false) throw new Error(`项目目录不存在：${selected.path}`)
      await shell.openPath(selected.path)
    },
    openAttachment: async (filePath) => {
      if (!isAttachmentPath(filePath)) throw new Error('只能打开 Astra Desktop 的附件文件。')
      const error = await shell.openPath(filePath)
      if (error) throw new Error(error)
    },
    openExternal: (url) => openExternalUrl(String(url)),
    readDocument: (filePath) => {
      const workspace = activeWorkspace()
      if (workspace.available === false) throw new Error('项目目录不存在。')
      return readDocumentPreview(workspace.path, String(filePath))
    },
    openDocument: async (filePath, target = 'default') => {
      const workspace = activeWorkspace()
      const resolved = await resolveDocumentFile(workspace.path, String(filePath))
      let application: string | undefined
      if (target === 'choose') {
        const result = await dialog.showOpenDialog(window!, {
          title: '选择打开方式',
          defaultPath: '/Applications',
          properties: ['openFile'],
        })
        if (result.canceled || !result.filePaths[0]) return
        application = result.filePaths[0]
      }
      const command = documentOpenCommand(target, resolved, application)
      if (command) {
        await runCli(command.executable, command.args, workspace.path)
        return
      }
      const error = await shell.openPath(resolved)
      if (error) throw new Error(error)
    },
    saveDocumentAs: async (filePath) => {
      const workspace = activeWorkspace()
      const resolved = await resolveDocumentFile(workspace.path, String(filePath))
      const result = await dialog.showSaveDialog(window!, {
        title: '另存为',
        buttonLabel: '保存',
        defaultPath: path.join(app.getPath('downloads'), path.basename(resolved)),
      })
      if (result.canceled || !result.filePath) return null
      return copyWorkspaceDocument(workspace.path, resolved, result.filePath)
    },
    readDocumentContent: (filePath) => readWorkspaceDocumentContent(activeWorkspace().path, String(filePath)),
    revealDocument: async (filePath) => {
      const resolved = await resolveDocumentFile(activeWorkspace().path, String(filePath))
      shell.showItemInFolder(resolved)
    },
    writeClipboard: async (text) => {
      clipboard.writeText(String(text))
    },
    exportConversation,
    reviewConversationChanges: async (conversationId, messageId) => {
      const { changes } = conversationChangeSet(conversationId, messageId)
      return { patch: await readWorkspaceChangeSetPatch(changes) }
    },
    undoConversationChanges: async (conversationId, messageId) => {
      const { conversation, changes } = conversationChangeSet(conversationId, messageId)
      const data = store.getCurrent()
      const workspaceBusy = [...activeTurns.values()].some((turn) => turn.workspaceId === conversation.workspaceId)
        || [...startingTurns].some((id) => data.conversations.find((item) => item.id === id)?.workspaceId === conversation.workspaceId)
      if (workspaceBusy) throw new Error('工作区中还有任务正在运行，请完成或停止后再撤销。')
      await undoWorkspaceChangeSet(workspaceForConversation(conversation).path, changes)
      changes.undoneAt = new Date().toISOString()
      await persistConversationSnapshot(conversation)
      await store.save()
      await broadcast()
      return changes
    },
    restoreConversationCheckpoint: async (conversationId, messageId) => {
      const { conversation, changes } = conversationChangeSet(conversationId, messageId)
      if (changes.undoneAt) throw new Error('此检查点的代码已经恢复，请使用会话分支继续。')
      const data = store.getCurrent()
      const workspaceBusy = [...activeTurns.values()].some((turn) => turn.workspaceId === conversation.workspaceId)
        || [...startingTurns].some((id) => data.conversations.find((item) => item.id === id)?.workspaceId === conversation.workspaceId)
      if (workspaceBusy) throw new Error('工作区中还有任务正在运行，请完成或停止后再恢复检查点。')
      planConversationCheckpoint(conversation, messageId)
      await undoWorkspaceChangeSet(workspaceForConversation(conversation).path, changes)
      changes.undoneAt = new Date().toISOString()
      await persistConversationSnapshot(conversation)
      const { conversation: checkpoint } = await createMessageBranch(conversationId, messageId, 'checkpoint')
      return checkpoint
    },
    browser: browserApi,
    onEvent: (listener) => subscribe('astra:event', listener),
    onRunningChange: (listener) => subscribe('astra:running', listener),
    onApproval: (listener) => subscribe('astra:approval', listener),
    onNotificationNavigate: (listener) => subscribe('astra:notificationNavigate', listener),
    onSnapshot: (listener) => subscribe('astra:snapshot', listener),
    onBrowserState: (listener) => subscribe('astra:browserState', listener),
    onAutomationState: (listener) => subscribe('astra:automationState', listener),
    onVoiceState: (listener) => subscribe('astra:voiceState', listener),
    onUpdateState: (listener) => subscribe('astra:updateState', listener),
    onCodexImportProgress: (listener) => subscribe('astra:codexImportProgress', listener),
  }
  for (const [key, value] of Object.entries(api)) {
    if (key.startsWith('on') || key === 'browser') continue
    ipcMain.handle(`astra:${key}`, async (_event, ...args: unknown[]) => {
      try {
        return await (value as (...input: unknown[]) => Promise<unknown>)(...args)
      } catch (error) {
        throw new Error(errorText(error))
      }
    })
  }
  for (const [key, value] of Object.entries(browserApi)) {
    ipcMain.handle(`astra:browser.${key}`, async (_event, ...args: unknown[]) => {
      try {
        return await (value as (...input: unknown[]) => Promise<unknown>)(...args)
      } catch (error) {
        throw new Error(errorText(error))
      }
    })
  }
}

function subscribe<T>(channel: string, listener: (value: T) => void): () => void {
  const handler = (_event: Electron.IpcMainEvent, value: T) => listener(value)
  ipcMain.on(channel, handler)
  return () => ipcMain.removeListener(channel, handler)
}

async function addWorkspace(workspacePath: string): Promise<Workspace> {
  const resolved = path.resolve(workspacePath)
  const definition = workspaceDefinition(resolved)
  const data = await store.load()
  if (data.restrictWorkspaces && !isAllowedWorkspacePath(resolved)) {
    throw new Error('此工作区不在 Astra Desktop 的保留列表中。')
  }
  await mkdir(resolved, { recursive: true })
  const existing = data.workspaces.find((item) => item.path === resolved)
  if (existing) {
    existing.name = definition.name
    existing.available = true
    return existing
  }
  const workspace: Workspace = { id: crypto.randomUUID(), path: resolved, name: definition.name, available: true }
  data.workspaces.push(workspace)
  if (data.restrictWorkspaces) {
    const policy = applyWorkspacePolicy(data)
    data.workspaces = policy.workspaces
    data.conversations = policy.conversations
    data.settings = policy.settings
  }
  await store.save()
  return workspace
}

async function createWorkspace(name: string): Promise<Workspace> {
  const normalized = normalizeWorkspaceName(name)
  const root = path.join(app.getPath('userData'), 'workspaces')
  const data = await store.load()
  const definition = DESKTOP_WORKSPACES.find((item) => item.name === normalized || item.directory === normalized)
  const resolved = path.resolve(root, definition?.directory || normalized)
  if (path.dirname(resolved) !== root) throw new Error('工作区路径无效。')
  const existing = data.workspaces.find((item) => item.path === resolved)
  if (existing) {
    existing.available = true
    existing.managed = true
    await store.save()
    return existing
  }
  await mkdir(resolved, { recursive: true })
  const workspace: Workspace = {
    id: crypto.randomUUID(),
    path: resolved,
    name: normalized,
    available: true,
    managed: true,
  }
  data.workspaces.push(workspace)
  if (data.restrictWorkspaces) {
    const policy = applyWorkspacePolicy(data)
    data.workspaces = policy.workspaces
    data.conversations = policy.conversations
    data.settings = policy.settings
  }
  await store.save()
  return workspace
}

async function setupAutomation(): Promise<void> {
  await automationBridge?.stop()
  automationBridge = null
  automationService = null
  desktopDriver = null
  if (!browserManager) return
  const manager = browserManager
  desktopDriver = new DesktopAutomationDriver((state) => {
    window?.webContents.send('astra:automationState', state)
  })
  automationService = new AutomationService(manager, desktopDriver)
  automationBridge = new AutomationBridge(automationService, async (conversationId) => automationProcesses.has(conversationId))
  try {
    await automationBridge.start()
  } catch (error) {
    desktopDriver.reportError(errorText(error))
  }
}

async function setupFeatureServices(): Promise<void> {
  await store.load()
  voiceInputService?.dispose()
  voiceInputService = new VoiceInputService({ packaged: app.isPackaged })
  voiceInputService.subscribe((state) => {
    window?.webContents.send('astra:voiceState', state)
  })
  updateService?.dispose()
  updateService = new UpdateService({
    packaged: app.isPackaged,
    currentVersion: app.getVersion(),
    defaultFeedUrl: buildInfo.updateFeedUrl,
    runtimeFeedUrl: process.env.ASTRA_DESKTOP_UPDATE_FEED_URL,
    getFeedUrl: () => store.getCurrent().settings.updateFeedUrl,
    updater: autoUpdater,
  })
  updateService.subscribe((state) => {
    window?.webContents.send('astra:updateState', state)
  })
  scheduledTaskService = new ScheduledTaskService({
    store,
    launcher: launchScheduledTask,
    busyChecker: scheduledWorkspaceBusy,
    callbacks: {
      onRunChange: (run) => {
        if (TERMINAL_SCHEDULED_STATUSES.has(run.status)) {
          scheduledRunWaiters.get(run.id)?.()
          scheduledRunWaiters.delete(run.id)
          if (run.status === 'failed' || run.status === 'interrupted') {
            void denyScheduledApprovals(run.id)
          }
        }
        void broadcast()
      },
      onApprovalRequired: () => void broadcast(),
      onError: (error) => console.error('Scheduled task error:', errorText(error)),
    },
  })
}

function requireUpdateService(): UpdateService {
  if (!updateService) throw new Error('更新服务尚未就绪。')
  return updateService
}

function requireScheduledTaskService(): ScheduledTaskService {
  if (!scheduledTaskService) throw new Error('定时任务服务尚未就绪。')
  return scheduledTaskService
}

async function cancelScheduledRun(runId: string): Promise<ScheduledTaskRun> {
  const service = requireScheduledTaskService()
  const run = service.listRuns().find((item) => item.id === runId)
  if (!run) throw new Error('定时任务运行不存在。')
  if (TERMINAL_SCHEDULED_STATUSES.has(run.status)) return run
  const cancelled = await service.cancelRun(runId)
  if (run.conversationId && activeTurns.has(run.conversationId)) {
    await interruptConversation(run.conversationId).catch(() => undefined)
  }
  return cancelled
}

async function createWindow(): Promise<void> {
  window = new BrowserWindow({
    width: 1440,
    height: 900,
    minWidth: 390,
    minHeight: 620,
    title: 'Astra Desktop',
    titleBarStyle: 'hiddenInset',
    trafficLightPosition: { x: 18, y: 18 },
    backgroundColor: '#f7f8fa',
    webPreferences: {
      preload: path.join(__dirname, '../preload/index.cjs'),
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
    },
  })
  browserManager = new BrowserManager(window)
  window.on('close', (event) => {
    closeGuard.handleClose(event)
  })
  window.on('closed', () => {
    browserManager?.destroy()
    browserManager = null
    void automationBridge?.stop()
    automationBridge = null
    automationService = null
    desktopDriver = null
    window = null
  })
  window.webContents.setWindowOpenHandler(({ url }) => {
    if (url.startsWith('https://')) void shell.openExternal(url)
    return { action: 'deny' }
  })
  window.webContents.on('will-navigate', (event) => event.preventDefault())
  if (!app.isPackaged && process.env.ELECTRON_RENDERER_URL) {
    await window.loadURL(process.env.ELECTRON_RENDERER_URL)
  } else {
    await window.loadFile(path.join(__dirname, '../renderer/index.html'))
  }
  await setupAutomation()
}

if (!singleInstanceLock) {
  app.quit()
} else {
  app.on('second-instance', () => {
    if (!window || window.isDestroyed()) return
    window.show()
    window.focus()
  })

  app.whenReady().then(async () => {
    registerAttachmentProtocol()
    await startCollaborationServer().catch(() => undefined)
    registerIpc()
    await setupFeatureServices()
    await createWindow()
    setTimeout(() => { void updateService?.check() }, 1_200)
    notificationCenter.setPreferences((await store.load()).settings)
    notificationCenter.start()
    await ensureImportedResourcesActivated(
      codexImportRoot(),
      path.resolve(process.env.CODEX_HOME || path.join(os.homedir(), '.codex')),
    ).catch(() => undefined)
    try {
      executable = await findExecutable()
      const [authResult, modelResult, versionResult] = await Promise.all([
        readAuth(executable),
        readModels(executable).catch(() => []),
        runCli(executable, ['--version']).then((result) => result.stdout.trim().replace(/^astra\s+/i, '')).catch(() => ''),
      ])
      auth = authResult
      models = modelResult
      version = versionResult
      const data = await store.load()
      if (models.length > 0 && !models.some((model) => model.name === data.settings.model)) {
        data.settings.model = models[0].name
        await store.save()
      }
    } catch (error) {
      auth = { signedIn: false, summary: errorText(error) }
    }
    await recoverCollaborationTasksAfterRestart()
    await scheduledTaskService?.start()
    await broadcast()
  }).catch((error) => {
    console.error('Astra Desktop failed to start:', error)
    dialog.showErrorBox('Astra Desktop could not start', errorText(error))
    app.quit()
  })

  app.on('window-all-closed', () => {
    if (process.platform !== 'darwin') app.quit()
  })
  powerMonitor.on('resume', () => {
    void scheduledTaskService?.tick().catch((error) => console.error('Scheduled task catch-up failed:', errorText(error)))
  })
  app.on('before-quit', (event) => {
    if (closeGuard.handleClose(event)) return
    clearInterval(turnStallWatchdog)
    void collaborationServer?.stop()
    collaborationServer = null
    memoryStore?.close()
    memoryStore = null
    for (const conversationId of subagentPollers.keys()) stopSubagentPolling(conversationId)
    for (const current of liveProcesses) void stopProcessInstance(current)
    for (const current of workProcesses.values()) current.kill()
    workProcesses.clear()
    void automationBridge?.stop()
    void scheduledTaskService?.stop()
    voiceInputService?.dispose()
    updateService?.dispose()
    notificationCenter.destroy()
  })
  app.on('activate', () => {
    if (BrowserWindow.getAllWindows().length === 0) void createWindow()
  })
}
