import { app, BrowserWindow, clipboard, dialog, powerMonitor, protocol, shell } from 'electron'
import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { mkdir, readFile, stat, unlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { AstraProcess, turnParams } from './astra-process'
import { AstraLoginFlow } from './auth-login'
import { AppCloseGuard } from './app-close-guard'
import { describeTurnError, delay, isIntentionalInterruption, withActiveRunRetry } from './turn-recovery'
import { countRunningTasks, pauseRunningTurns } from './turn-shutdown'
import { findExecutable, readAuth, readModels, readSupportedVersion, refreshCredentials, runCli, startThreadWithAuthRecovery } from './cli'
import { DesktopStore } from './store'
import { DesktopIpc, type DesktopCommands } from './desktop-ipc'
import { ConversationPersistence } from './conversation-persistence'
import { extendConversationFromJournal, listAstraJournals, readAstraJournal, resolveAstraJournalSelection } from './journal'
import { codexImportRoot, detectCodexResources, importCodexSnapshot, isCodexImportConversationPath, resetCodexImportFiles } from './codex-import'
import { ensureImportedResourcesActivated, resetImportedCodexResources } from './imported-resources'
import { canUseImportedWorkspace, isCodexWorkspace } from './codex-workspace'
import { isAstraConversationPath, saveAstraConversationSnapshot } from './astra-conversations'
import { codexContinuationPrompt, findEmptyConversation, normalizeEmptyConversations, sideTaskContinuationPrompt } from './conversation-context'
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
import { authorizeAndSaveMcpOAuth } from './mcp-oauth'
import { CapabilityEventStore } from './capability-events'
import { readCapabilityCenter } from './capability-center'
import { completeMessageStep, completeRunningSteps, completeToolCall, startMessageStep, startToolStep, updateThinkingStep } from './run-steps'
import { applySubagentInspection, applySubagentStatusToParentStep, isSubagentControlAction, linkSubagentStep, messagesForRun, parseAstraSessionInspection } from './subagents'
import { attachmentRoot, isAttachmentPath, registerAttachmentProtocol, saveFileAttachments } from './attachments'
import { withFilePrompt } from './file-policy'
import { fileAccessSnapshot, inspectDocumentsAccess, openFilesAndFoldersSettings } from './file-access'
import { applyWorkspacePolicy, isAllowedWorkspacePath, workspaceName } from './workspace-policy'
import { activeWorkspaceConversationIds, applyWorkspaceMetadata, normalizeWorkspaceName, orderWorkspaces } from './workspace-metadata'
import { WorkspaceMemoryStore } from './workspace-memory'
import { buildWorkspaceBriefing, conversationReference, readProjectKnowledge } from './workspace-briefing'
import { collaborationContinuationPrompt, collaborationInstructionPrompt, collaborationInstructions, conversationListItem, conversationReadout, ConversationCollaborationServer, ensureCollaborationCli, referencedConversationsPrompt, validateCollaborationDispatch, type CollaborationRequest } from './conversation-collaboration'
import { interruptRecoveredConversationRuntime, planCollaborationRecovery } from './collaboration-recovery'
import { buildInfo } from './build-info'
import { DesktopNotificationCenter } from './notification-center'
import { captureWorkspaceTree, createWorkspaceChangeSet, disposeWorkspaceTree, readWorkspaceChangeSetPatch, type WorkspaceTreeSnapshot } from './change-set'
import { appendConversationCheckpoint, checkpointContinuationPrompt, checkpointHistory, isLatestConversationCheckpoint, readTaskCheckpointMessage, removeTaskCheckpointData, saveTaskCheckpointMessage } from './task-checkpoints'
import { launchAstraWorkContinue, launchAstraWorkStart, showAstraWork } from './work'
import { bindConversationThread, markQuietTurns, respondToApproval, resolveTurnExecutionContext, scheduledTaskExecution, TurnNotifications, type TurnExecutionContext } from './turn-execution'
import { ScheduledTaskService } from './scheduled-task-service'
import { VoiceInputService, openVoicePrivacySettings } from './speech-recognition'
import { isThemeMode, isThemePreset } from '@shared/appearance'
import { summarizeUsage } from '@shared/usage'
import type {
  Approval,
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
  WorkContinueInput,
  WorkRecord,
  WorkStartInput,
  Workspace,
  WorkspaceChangeSet,
  SendMessageResult,
  SendMessageTarget,
} from '@shared/types'

protocol.registerSchemesAsPrivileged([{
  scheme: 'astra-attachment',
  privileges: { standard: true, secure: true, supportFetchAPI: true, corsEnabled: true },
}])

const store = new DesktopStore()
let memoryStore: WorkspaceMemoryStore | null = null
let conversationSearchInitialized = false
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
const desktopIpc = new DesktopIpc(() => window)
let browserManager: BrowserManager | null = null
let desktopDriver: DesktopAutomationDriver | null = null
let automationService: AutomationService | null = null
let automationBridge: AutomationBridge | null = null
let voiceInputService: VoiceInputService | null = null
let scheduledTaskService: ScheduledTaskService | null = null
const scheduledRunWaiters = new Map<string, () => void>()
const scheduledAdmissions = new Map<string, Promise<void>>()
const scheduledCancellations = new Map<string, Promise<ScheduledTaskRun>>()
let executable = ''
let version = ''
let auth: AuthInfo = { signedIn: false, summary: '正在检查 Astra CLI…', loginState: 'idle' }
const loginFlow = new AstraLoginFlow({
  readStatus: readAuth,
  onChange: async (next) => {
    if (next.signedIn) await replaceCliModels(await readModels(executable).catch(() => []))
    auth = next
    await broadcast()
  },
})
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
const workOperations = new Set<string>()
const workProcesses = new Map<string, ChildProcessWithoutNullStreams>()
const startingTurnBaselines = new Map<string, WorkspaceTreeSnapshot>()
const interruptedTurns = new Set<string>()
const startingTurns = new Set<string>()
const conversationPersistence = new ConversationPersistence(store, isConversationBusy, indexConversationForSearch)
const queuedTurnDrains = new Set<string>()
const oauthFlows = new Map<string, AbortController>()
const TURN_STALL_TIMEOUT_MS = Number(process.env.ASTRA_DESKTOP_TURN_STALL_MS) || 5 * 60_000
const TURN_STALL_CHECK_MS = 15_000
const conversationCreations = new Map<string, Promise<Conversation>>()
const liveProcesses = new Set<AstraProcess>()
const collaborationSessions = new Map<string, { token: string; process: AstraProcess }>()
const pendingCollaborationDispatches = new Map<string, Promise<CollaborationTask>>()
const automationProcesses = new Map<string, AstraProcess>()
const approvals = new Map<string, { approval: Approval; process: AstraProcess }>()
const subagentPollers = new Map<string, NodeJS.Timeout>()
const subagentSyncs = new Map<string, Promise<void>>()
const SUBAGENT_POLL_MS = 1_200
const turnSettlements = new Set<Promise<void>>()
let pausingForQuit = false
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

async function snapshot(publish = false): Promise<DesktopSnapshot> {
  const data = await store.load()
  await conversationPersistence.recoverImportedWorkspaces()
  await conversationPersistence.hydrate()
  const busyIds = new Set(runningConversationIds())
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
  return desktopIpc.versionSnapshot({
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
    runningConversationIds: runningConversationIds(),
    quietConversationIds: [...activeTurns.values()].filter((turn) => turn.quiet).map((turn) => turn.conversationId),
    approvals: [...approvals.values()].map(({ approval }) => approval),
    notifications: notificationCenter.snapshot(),
    automation: currentAutomationState(),
    codexImport: data.codexImport || null,
    fileAccess: currentFileAccess(data.fileAccessGuideCompleted),
    settings: data.settings,
  }, publish)
}

async function broadcast(): Promise<void> {
  if (window && !window.isDestroyed()) await snapshot(true)
}

function setRunning(): void {
  desktopIpc.send('astra:running', runningConversationIds())
}

function runningConversationIds(): string[] {
  return [...new Set([...activeTurns.keys(), ...startingTurns.keys()])]
}

function isConversationBusy(id: string): boolean {
  return activeTurns.has(id) || startingTurns.has(id)
}

function runningTaskCount(): number {
  return countRunningTasks(runningConversationIds(), workProcesses)
}

function trackTurnSettlement(settlement: Promise<void>): void {
  turnSettlements.add(settlement)
  void settlement.then(
    () => turnSettlements.delete(settlement),
    () => turnSettlements.delete(settlement),
  )
}

async function replaceCliModels(nextModels: ModelInfo[]): Promise<void> {
  models = nextModels
  const data = await store.load()
  if (models.length > 0 && !models.some((model) => model.name === data.settings.model)) {
    data.settings.model = models[0].name
    await store.save()
  }
}

async function refreshCliConnection(): Promise<AuthInfo> {
  if (loginFlow.pending) return auth
  try {
    const candidate = await findExecutable()
    const nextVersion = await readSupportedVersion(candidate)
    const [nextAuth, nextModels] = await Promise.all([
      readAuth(candidate),
      readModels(candidate).catch(() => []),
    ])
    if (loginFlow.pending) return auth
    executable = candidate
    version = nextVersion
    auth = nextAuth
    await replaceCliModels(nextModels)
  } catch (error) {
    if (loginFlow.pending) return auth
    executable = ''
    version = ''
    models = []
    auth = { signedIn: false, summary: errorText(error), loginState: 'idle' }
  }
  return auth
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

function releaseProcess(current: AstraProcess): void {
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
}

async function stopProcessInstance(current: AstraProcess): Promise<void> {
  releaseProcess(current)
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
  if (!executable) throw new Error(auth.summary)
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
    return await startThread(current, workspace)
  } finally {
    await stopProcessInstance(current)
  }
}

async function startThread(current: AstraProcess, workspace: Workspace): Promise<string> {
  const result = await startThreadWithAuthRecovery(current, async () => {
    try {
      await refreshCredentials(executable, workspace.path)
    } finally {
      const currentAuth = await readAuth(executable)
      if (!loginFlow.pending) {
        auth = currentAuth
        await broadcast()
      }
    }
  })
  const id = (result.thread as { id?: string })?.id
  if (!id) throw new Error('Astra did not return a session ID.')
  return id
}

const TERMINAL_SCHEDULED_STATUSES = new Set<ScheduledTaskRunStatus>([
  'completed',
  'failed',
  'interrupted',
  'skipped',
])

function assertScheduledRunActive(runId: string): void {
  const run = store.getCurrent().scheduledRuns.find((item) => item.id === runId)
  if (!run || TERMINAL_SCHEDULED_STATUSES.has(run.status) || scheduledCancellations.has(runId)) {
    throw new Error('定时任务运行已取消或结束。')
  }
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
  assertScheduledRunActive(run.id)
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
  await conversationPersistence.save(conversation)
  await store.save()
  const completion = waitForScheduledRun(run.id)
  try {
    await startTurn(conversation, task.prompt, [], undefined, false, execution)
    await completion
  } finally {
    scheduledRunWaiters.delete(run.id)
  }
}

function scheduledWorkspaceBusy(workspaceId: string): boolean {
  const data = store.getCurrent()
  const workspace = data.workspaces.find((item) => item.id === workspaceId)
  if (!workspace || workspace.available === false) return true
  if ([...activeTurns.values()].some((turn) => turn.workspaceId === workspaceId)) return true
  if ([...startingTurns].some((id) => data.conversations.find((item) => item.id === id)?.workspaceId === workspaceId)) return true
  return data.works.some((work) => work.workspaceId === workspaceId && work.activity === 'working')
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
    messageSnapshot?: ChatMessage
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
    ...(input.runtimeId ? { runtimeId: input.runtimeId } : {}),
    ...(input.fileCount !== undefined ? { fileCount: input.fileCount } : {}),
    ...(input.additions !== undefined ? { additions: input.additions } : {}),
    ...(input.deletions !== undefined ? { deletions: input.deletions } : {}),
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
  const evicted = appendConversationCheckpoint(conversation, checkpoint)
  await Promise.all(evicted.map((item) => removeTaskCheckpointData(item).catch(() => undefined)))
  return checkpoint
}

async function persistCheckpointState(conversation: Conversation): Promise<void> {
  await conversationPersistence.save(conversation)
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
        await failTurn(conversation.id, 'Astra CLI 连接中断，未收到任务结果。', { connectionLost: true })
      }
    },
    trackTurnSettlement,
    (error) => console.error('Could not process Astra turn notification:', error),
  )
  notifications.attach(current, () => releaseProcess(current))
  try {
    const { threadId, created, restartedRuntime } = await bindConversationThread(
      current, conversation, () => startThread(current, workspace), freshRuntime,
    )
    if (created) {
      conversation.runtimeId = threadId
      conversation.contextSeeded = false
      await store.save()
    }
    conversation.resumeUnavailable = false
    return { current, threadId, restartedRuntime, notifications }
  } catch (error) {
    await stopProcessInstance(current)
    throw error
  }
}

function streamingMessage(conversation: Conversation): ChatMessage {
  return [...conversation.messages].reverse().find((message) => message.role === 'assistant') || conversation.messages.at(-1)!
}

function messageSteps(message: ChatMessage): NonNullable<ChatMessage['steps']> {
  message.steps ||= []
  return message.steps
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
  await conversationPersistence.save(subagent)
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
    await conversationPersistence.save(parent)
    for (const subagent of candidates) {
      if (matched.has(subagent.id)) await conversationPersistence.save(subagent)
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
    await conversationPersistence.save(subagent)
  }
  if (parent) await conversationPersistence.save(parent)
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
          await conversationPersistence.save(conversation)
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
      if (message?.role === 'assistant') completeToolCall(message, name, item.durationMs, now)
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
      for (const tool of message.tools) {
        if (tool.status === 'running') tool.status = status === 'completed' ? 'completed' : 'failed'
      }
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
    clearApprovals(conversationId)
    desktopIpc.publishAstraEvent(conversationId, method, params)
    void broadcast()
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
      await conversationPersistence.save(conversation)
      await store.save()
    } finally {
      await disposeWorkspaceTree(active.changeBaseline).catch(() => undefined)
      stopSubagentPolling(conversationId)
      activeTurns.delete(conversationId)
      interruptedTurns.delete(conversationId)
      clearApprovals(conversationId)
      setRunning()
      await stopProcessInstance(current)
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
  desktopIpc.publishAstraEvent(conversationId, method, params, messageDelta)
  if (!messageDelta || resumedOutput) void broadcast()
}

async function failTurn(
  conversationId: string,
  text: string,
  { assistantMessageId, connectionLost = false }: { assistantMessageId?: string; connectionLost?: boolean } = {},
): Promise<void> {
  const active = activeTurns.get(conversationId)
  const changeBaseline = active?.changeBaseline || startingTurnBaselines.get(conversationId)
  try {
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
        text: interrupted && !connectionLost ? 'Task stopped.' : text,
        createdAt: new Date().toISOString(),
        status: interrupted ? 'interrupted' : 'failed',
        tools: [],
      }
      conversation.messages.push(outcomeMessage)
      conversation.updatedAt = new Date().toISOString()
      if (streaming) await attachWorkspaceChangeSet(conversation, message, changeBaseline)
      await finalizeTurnCheckpoint(conversation, active, interrupted ? 'interrupted' : 'failed', message)
      await conversationPersistence.save(conversation)
      await store.save()
    }
    await finishCollaborationTask(active?.collaborationTaskId, interrupted ? 'interrupted' : 'failed', undefined, text)
    if (conversation) {
      notifyTurnResult(conversation, outcomeMessage, interrupted ? 'interrupted' : 'failed', active?.collaborationTaskId)
      await settleScheduledConversation(conversation, interrupted ? 'interrupted' : 'failed', outcomeMessage, text)
    }
    setRunning()
    void broadcast()
  } finally {
    if (active) await disposeWorkspaceTree(active.changeBaseline).catch(() => undefined)
  }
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
      status: existing ? (isConversationBusy(existing.id) ? 'running' : 'update') : 'new',
    })
  }
  return items
}

async function importHistory(sourcePaths: string[]): Promise<{ imported: number; updated: number }> {
  const selectedPaths = resolveAstraJournalSelection(await listAstraJournals(), sourcePaths)
  if (selectedPaths.length === 0) return { imported: 0, updated: 0 }
  await conversationPersistence.hydrate()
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
      if (isConversationBusy(existing.id) || existing.snapshotReadError || !extendConversationFromJournal(existing, journal)) continue
      await conversationPersistence.save(existing)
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
    indexConversationForSearch(conversation)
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
  await rebuildConversationSearch()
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
  if (conversationIds.some((id) => isConversationBusy(id))) {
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
  current.deletedConversationIds = current.deletedConversationIds.filter((id) => !id.startsWith('codex:'))
  if (current.workspaces.length === 0) {
    const home = app.getPath('home')
    current.workspaces = [{ id: crypto.randomUUID(), path: home, name: workspaceName(home), available: true }]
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
  conversationPersistence.resetImportRecovery()
  await store.save()
  await broadcast()
  return { removedWorkspaces: importedWorkspaceIds.size, removedConversations: conversationIds.length, worktreeWarnings }
}

async function getWorkspaceBriefing(workspaceId?: string) {
  await conversationPersistence.hydrate()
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

async function getUsageSummary(range: Parameters<typeof summarizeUsage>[1]['range'], workspaceId?: string) {
  await conversationPersistence.hydrate()
  const data = await store.load()
  return summarizeUsage(data.conversations, { range, workspaceId })
}

function indexConversationForSearch(conversation: Conversation): void {
  if (!conversationSearchInitialized) return
  const data = store.getCurrent()
  if (!data.conversations.some((item) => item.id === conversation.id)) return
  const workspace = data.workspaces.find((item) => item.id === conversation.workspaceId)
  if (!workspace) return
  try {
    workspaceMemories().indexConversation(conversation, workspace)
  } catch {
    console.warn('Could not update the local conversation search index.')
  }
}

async function rebuildConversationSearch(): Promise<void> {
  try {
    await conversationPersistence.recoverImportedWorkspaces()
    await conversationPersistence.hydrate()
    const data = await store.load()
    workspaceMemories().syncConversations(data.conversations, data.workspaces)
  } catch {
    console.warn('Could not rebuild the local conversation search index.')
  } finally {
    conversationSearchInitialized = true
  }
}

async function searchConversations(query: string, allWorkspaces = false) {
  return workspaceMemories().searchConversations(String(query || '').slice(0, 500), allWorkspaces ? null : activeWorkspace().id)
}

async function referenceConversations(ids: string[]): Promise<Conversation> {
  const uniqueIds = [...new Set(ids)]
  if (uniqueIds.length === 0) throw new Error('请选择至少一个要引用的会话。')
  if (uniqueIds.length > 5) throw new Error('每个新任务最多引用 5 个会话。')
  await conversationPersistence.hydrate()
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
  await conversationPersistence.hydrate()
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
  await conversationPersistence.save(conversation)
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
    await conversationPersistence.save(origin)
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
  await conversationPersistence.hydrate()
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
  await conversationPersistence.save(target!)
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
    for (const current of workProcesses.values()) current.kill()
    workProcesses.clear()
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
  await conversationPersistence.hydrate()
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
  await conversationPersistence.save(origin)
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
  await conversationPersistence.hydrate()
  const data = await store.load()
  const origin = data.conversations.find((item) => item.id === request.originConversationId)
  if (!origin) throw new Error('来源对话不存在或已被删除。')
  if (request.command === 'list') {
    return data.conversations.filter((conversation) => conversation.workspaceId === origin.workspaceId)
      .map((conversation) => ({
        ...conversationListItem(conversation, isConversationBusy(conversation.id)),
        self: conversation.id === origin.id,
        dispatchEligible: conversation.id !== origin.id && !conversation.archivedAt && !conversation.sideTask && !conversation.resumeUnavailable,
      }))
  }
  if (request.command === 'read') {
    const target = data.conversations.find((item) => item.id === request.args[0] && item.workspaceId === origin.workspaceId)
    if (!target) throw new Error('目标对话不存在或不在当前工作区。')
    return conversationReadout(target, isConversationBusy(target.id))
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
  await conversationPersistence.hydrate()
  const data = await store.load()
  for (const conversation of data.conversations) {
    if (interruptRecoveredConversationRuntime(conversation)) await conversationPersistence.save(conversation)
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

async function createConversation(workspaceId?: string, activate = true): Promise<Conversation> {
  const data = await store.load()
  const workspace = workspaceId ? data.workspaces.find((item) => item.id === workspaceId) : activeWorkspace()
  if (!workspace) throw new Error('目标工作区已不存在。')
  const select = (id: string) => {
    if (activate && data.settings.activeWorkspaceId === workspace.id) {
      data.settings.activeConversationId = id
    }
  }
  const pending = conversationCreations.get(workspace.id)
  if (pending) return pending
  const creation = (async (): Promise<Conversation> => {
    await conversationPersistence.hydrate()
    const busyIds = new Set(runningConversationIds())
    const empty = findEmptyConversation(data.conversations, workspace.id, data.settings.activeConversationId, busyIds)
    if (empty) {
      empty.unread = false
      select(empty.id)
      await store.save()
      await broadcast()
      return empty
    }
    const id = await startNativeThreadId(workspace)
    if (!data.workspaces.includes(workspace)) throw new Error('目标工作区已不存在。')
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
    select(id)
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
  execution?: TurnExecutionContext,
  onMessageRecorded?: () => void,
): Promise<void> {
  const conversationId = conversation.id
  if (conversation.snapshotReadError) throw new Error(conversation.snapshotReadError)
  if (pausingForQuit) throw new Error('Astra Desktop 正在暂停任务并退出。')
  if (isConversationBusy(conversationId)) throw new Error('This conversation is still working on the previous task.')
  interruptedTurns.delete(conversationId)
  const findDraft = () => conversation.messages.find((message) => (
    message.id === queuedMessageId && message.role === 'user' && message.status === 'queued'
  ))
  let queuedMessage = queuedMessageId ? findDraft() : undefined
  if (queuedMessageId && !queuedMessage) return
  startingTurns.add(conversationId)
  let current: AstraProcess | null = null
  let pendingUserMessageId: string | undefined
  let assistantMessage: ChatMessage | undefined
  let turnCheckpointId: string | undefined
  let changeBaseline: WorkspaceTreeSnapshot | null = null
  const scheduledRunId = execution?.scheduledRunId
  let finishAdmission: (() => void) | undefined
  let baselineTransferred = false
  try {
    const data = await store.load()
    const effectiveExecution = resolveTurnExecutionContext(data.settings, execution)
    if (effectiveExecution.scheduledRunId) assertScheduledRunActive(effectiveExecution.scheduledRunId)
    const collaborationTaskId = queuedMessage?.collaborationTaskId
    const continuationTaskId = queuedMessage?.continuationOfTaskId
    const collaborationTask = collaborationTaskId ? data.collaborationTasks.find((task) => task.id === collaborationTaskId) : undefined
    const continuationTask = continuationTaskId ? data.collaborationTasks.find((task) => task.id === continuationTaskId) : undefined
    const origin = collaborationTask ? data.conversations.find((item) => item.id === collaborationTask.originConversationId) : undefined
    const continuationTarget = continuationTask ? data.conversations.find((item) => item.id === continuationTask.targetConversationId) : undefined
    const codexSeed = conversation.source === 'codex' && !conversation.contextSeeded
    const branchSeed = conversation.branchSeed && !conversation.contextSeeded
    const sideTaskParent = conversation.sideTask && conversation.parentId && !conversation.contextSeeded
      ? data.conversations.find((item) => item.id === conversation.parentId)
      : undefined
    const references = !conversation.referencesSeeded ? conversation.references : undefined
    const referenceSeed = Boolean(references?.length)
    const withReferences = (text: string) => references?.length ? referencedConversationsPrompt(references, text) : text
    const workspace = workspaceForConversation(conversation)
    changeBaseline = await captureWorkspaceTree(workspace.path).catch(() => null)
    if (changeBaseline) startingTurnBaselines.set(conversationId, changeBaseline)
    const instructions = workspace.instructionsEnabled === false ? null : await readWorkspaceInstructions(workspace)
    const turnInstructions = [
      instructions?.content,
      collaborationServer && !effectiveExecution.scheduledRunId ? collaborationInstructions() : '',
    ].filter(Boolean).join('\n\n')

    let requestText = ''
    let titleSource = ''
    const recordTurn = () => {
      const now = new Date().toISOString()
      if (queuedMessage) {
        prompt = queuedMessage.text
        attachments = queuedMessage.attachments || []
        pendingUserMessageId = queuedMessage.id
        queuedMessage.status = 'completed'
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
      if (collaborationTask) {
        collaborationTask.status = 'running'
        collaborationTask.updatedAt = now
      }
      requestText = collaborationTask
        ? collaborationInstructionPrompt(collaborationTask, origin?.title || '来源对话')
        : continuationTask
          ? collaborationContinuationPrompt(continuationTask, continuationTarget?.title || '目标对话', prompt)
          : prompt || '请阅读这些文件，总结关键内容。'
      seedConversationContext(
        conversation,
        models.find((model) => model.name === effectiveExecution.model),
        [
          ...attachments.map((attachment) => attachment.name),
          ...(instructions?.content.trim() ? [instructions.path] : []),
        ],
        new Date(now),
      )
      assistantMessage = {
        id: crypto.randomUUID(),
        role: 'assistant',
        text: '',
        createdAt: now,
        status: 'streaming',
        tools: [],
        steps: [],
        model: effectiveExecution.model,
      }
      conversation.messages.push(assistantMessage)
      onMessageRecorded?.()
      titleSource = prompt || `文件附件 × ${attachments.length}`
      if (conversation.title === 'New conversation') {
        conversation.title = titleSource.length > 42 ? `${titleSource.slice(0, 42)}…` : titleSource
      }
      conversation.updatedAt = now
    }

    const persistRecordedTurn = async (message: ChatMessage) => {
      const checkpoint = await createTaskCheckpoint(conversation, {
        messageId: message.id,
        kind: 'turn_started',
        label: `开始 · ${titleSource.slice(0, 80)}`,
        status: 'running',
        runtimeId: conversation.runtimeId,
      })
      turnCheckpointId = checkpoint.id
      await conversationPersistence.save(conversation)
      await store.save()
      await broadcast()
    }

    if (!queuedMessageId) {
      recordTurn()
      await persistRecordedTurn(assistantMessage!)
    }

    let historyReseeded = false
    let queuedPersistence: Promise<void> | undefined
    const dispatched = await withActiveRunRetry(async () => {
      if (current) {
        await stopProcessInstance(current)
        current = null
      }
      const bound = await bindConversation(conversation, freshRuntime, effectiveExecution)
      current = bound.current
      if (effectiveExecution.scheduledRunId) assertScheduledRunActive(effectiveExecution.scheduledRunId)
      if (queuedMessageId && !assistantMessage) {
        // Keep the draft editable during preparation. Claim the current value at the RPC boundary.
        queuedMessage = findDraft()
        if (!queuedMessage || pausingForQuit) {
          await stopProcessInstance(bound.current)
          current = null
          return null
        }
        recordTurn()
      }

      const priorMessages = conversation.messages.filter((message) => (
        message.id !== pendingUserMessageId && message.id !== assistantMessage?.id && message.status !== 'queued'
      ))
      const priorConversation = { ...conversation, messages: priorMessages }
      const useRestartHistory = bound.restartedRuntime && priorMessages.length > 0 && !codexSeed && !branchSeed && !sideTaskParent
      historyReseeded ||= useRestartHistory
      const promptWithHistory = () => {
        if (codexSeed || branchSeed || useRestartHistory) {
          const historyPrompt = codexContinuationPrompt(priorConversation, requestText)
          return withReferences(historyPrompt)
        }
        if (sideTaskParent) return withReferences(sideTaskContinuationPrompt(sideTaskParent, requestText))
        return withReferences(requestText)
      }
      const turnText = withFilePrompt(promptWithHistory(), attachments)
      if (scheduledRunId) {
        assertScheduledRunActive(scheduledRunId)
        if (!finishAdmission) {
          scheduledAdmissions.set(scheduledRunId, new Promise<void>((resolve) => { finishAdmission = resolve }))
        }
      }
      const admission = current.request('turn/start', turnParams(bound.threadId, turnText, {
        model: effectiveExecution.model,
        permissionMode: effectiveExecution.permissionMode,
        reasoningEffort: models.find((model) => model.name === effectiveExecution.model)?.reasoningEfforts.includes(effectiveExecution.reasoningEffort || '')
          ? effectiveExecution.reasoningEffort
          : undefined,
        workspaceInstructions: turnInstructions,
        developerInstructions: effectiveExecution.scheduledRunId ? undefined : automationInstructions(),
      }))
      if (queuedMessageId) queuedPersistence ??= persistRecordedTurn(assistantMessage!)
      // Finish the draft write before retrying or recording an admission failure.
      const [result, persistence] = await Promise.allSettled([admission, queuedPersistence])
      if (result.status === 'rejected') throw result.reason
      const id = (result.value.turn as { id?: string })?.id
      if (!id) throw new Error('Astra did not return a task ID.')
      return {
        ...bound,
        turnId: id,
        localSaveError: persistence.status === 'rejected' ? errorText(persistence.reason) : undefined,
      }
    })
    if (!dispatched) return
    const { turnId, notifications, current: acceptedProcess, threadId, localSaveError } = dispatched
    if (localSaveError !== undefined) {
      conversation.messages.push({
        id: crypto.randomUUID(),
        role: 'system',
        text: `Astra 已接收这条消息，但本地会话保存失败：${localSaveError}`,
        createdAt: new Date().toISOString(),
        status: 'failed',
        tools: [],
      })
    }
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
    baselineTransferred = true
    const runningCheckpoint = conversation.checkpoints?.find((item) => item.id === turnCheckpointId)
    if (runningCheckpoint) runningCheckpoint.runtimeId = conversation.runtimeId
    if (codexSeed || branchSeed || sideTaskParent || historyReseeded) {
      conversation.contextSeeded = true
    }
    if (referenceSeed) conversation.referencesSeeded = true
    startingTurns.delete(conversationId)
    setRunning()
    notifications.activate(turnId)
    void broadcast()
    if (codexSeed || branchSeed || sideTaskParent || historyReseeded || referenceSeed) {
      await store.save().catch((error) => console.error('Could not save active turn metadata:', error))
    }
  } catch (error) {
    startingTurns.delete(conversationId)
    if (scheduledRunId && (scheduledCancellations.has(scheduledRunId)
      || store.getCurrent().scheduledRuns.some((run) => run.id === scheduledRunId && run.status === 'interrupted'))) {
      interruptedTurns.add(conversationId)
    }
    await failTurn(conversationId, describeTurnError(error), { assistantMessageId: assistantMessage?.id })
    await finishCollaborationTask(queuedMessage?.collaborationTaskId, 'failed', undefined, describeTurnError(error))
    if (current) await stopProcessInstance(current)
    throw error
  } finally {
    if (scheduledRunId && finishAdmission) {
      scheduledAdmissions.delete(scheduledRunId)
      finishAdmission()
    }
    startingTurns.delete(conversationId)
    startingTurnBaselines.delete(conversationId)
    if (!baselineTransferred) {
      await disposeWorkspaceTree(changeBaseline).catch(() => undefined)
      setRunning()
      void broadcast()
    }
  }
}

async function compactConversation(id: string): Promise<void> {
  await conversationPersistence.hydrate()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === id)
  if (!conversation) throw new Error('Conversation not found.')
  if (isConversationBusy(id)) throw new Error('请先停止运行中的任务，再手动压缩上下文。')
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
  await conversationPersistence.save(conversation)
  await store.save()
  await broadcast()
}

async function drainQueuedMessages(conversationId: string): Promise<void> {
  if (pausingForQuit || isConversationBusy(conversationId) || queuedTurnDrains.has(conversationId)) return
  queuedTurnDrains.add(conversationId)
  try {
    while (!pausingForQuit && !isConversationBusy(conversationId)) {
      const conversation = store.getCurrent().conversations.find((item) => item.id === conversationId)
      const queued = conversation?.messages.find((message) => message.role === 'user' && message.status === 'queued')
      if (!conversation || !queued) return
      await startTurn(conversation, '', [], queued.id)
    }
  } catch (error) {
    await store.save()
    await broadcast()
    throw error
  } finally {
    queuedTurnDrains.delete(conversationId)
  }
}

async function sendMessage(target: SendMessageTarget, text: string, files: FileAttachmentInput[] = []): Promise<SendMessageResult> {
  let recorded = false
  try {
    const prompt = text.trim()
    if (!prompt && files.length === 0) throw new Error('Enter a message or attach a file first.')
    await conversationPersistence.hydrate()
    const data = store.getCurrent()
    const { workspaceId, conversationId } = target
    if (!data.workspaces.some((item) => item.id === workspaceId)) throw new Error('目标工作区已不存在。')
    let conversation = data.conversations.find((item) => item.id === conversationId && item.workspaceId === workspaceId)
    if (conversationId !== null && !conversation) throw new Error('目标会话已删除或移出该工作区。')
    if (conversation?.snapshotReadError) throw new Error(conversation.snapshotReadError)
    if (conversation?.source === 'codex' && conversation.resumeUnavailable) {
      throw new Error('此 Codex 会话仅可查看。可重新导入该工作区后续聊。')
    }
    const attachments = await saveFileAttachments(files)
    if (!conversation || conversation.resumeUnavailable) conversation = await createConversation(workspaceId, false)
    if (!data.conversations.includes(conversation)) throw new Error('目标会话已不存在。')
    const resolvedId = conversation.id
    const markRecorded = () => {
      recorded = true
      if (data.settings.activeWorkspaceId === workspaceId && data.settings.activeConversationId === conversationId) {
        data.settings.activeConversationId = resolvedId
      }
    }
    if (conversation.archivedAt) {
      delete conversation.archivedAt
      await conversationPersistence.save(conversation)
      await store.save()
    }
    const shouldQueue = isConversationBusy(conversation.id)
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
      markRecorded()
      const titleSource = prompt || `文件附件 × ${attachments.length}`
      if (conversation.title === 'New conversation') {
        conversation.title = titleSource.length > 42 ? `${titleSource.slice(0, 42)}…` : titleSource
      }
      conversation.updatedAt = now
      await conversationPersistence.save(conversation)
      await store.save()
      await broadcast()
    } else {
      await startTurn(conversation, prompt, attachments, undefined, false, undefined, markRecorded)
    }
    return { ok: true }
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : String(error), recorded }
  }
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
  await conversationPersistence.save(conversation)
  await store.save()
  await broadcast()
}

async function cancelQueuedMessage(conversationId: string, messageId: string): Promise<void> {
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  const message = conversation?.messages.find((item) => item.id === messageId && item.role === 'user')
  if (!conversation || !message) return
  if (message.status !== 'queued') throw new Error('消息已开始发送，可停止正在运行的任务。')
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
  await conversationPersistence.save(conversation)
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
  await conversationPersistence.hydrate()
  const data = await store.load()
  const targets = uniqueIds.map((id) => data.conversations.find((conversation) => conversation.id === id))
  if (targets.some((conversation) => !conversation)) throw new Error('部分会话不存在。')
  if (patch.archivedAt && targets.some((conversation) => conversation && (isConversationBusy(conversation.id)))) {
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
      if (conversation) await conversationPersistence.save(conversation)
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
  if (patch.archivedAt === null && patch.title === undefined) {
    for (const conversation of targets) {
      if (conversation) indexConversationForSearch(conversation)
    }
  }
  await broadcast()
}

async function removeSubagentsForParents(parentIds: ReadonlySet<string>): Promise<void> {
  const data = store.getCurrent()
  const removed = data.subagents.filter((item) => item.parentId && parentIds.has(item.parentId))
  if (removed.length === 0) return
  data.subagents = data.subagents.filter((item) => !removed.includes(item))
  for (const subagent of removed) {
    conversationPersistence.forget(subagent.id)
    if (!subagent.sourcePath || !isAstraConversationPath(subagent.sourcePath)) continue
    await unlink(subagent.sourcePath).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
    })
  }
}

async function deleteConversations(ids: string[]): Promise<void> {
  const uniqueIds = [...new Set(ids)]
  if (uniqueIds.length === 0) throw new Error('请选择至少一个会话。')
  if (uniqueIds.some((id) => isConversationBusy(id))) {
    throw new Error('请先停止运行中的任务，再永久删除会话。')
  }
  await conversationPersistence.hydrate()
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
    conversationPersistence.forget(id)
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
  await conversationPersistence.hydrate()
  const data = await store.load()
  const parent = data.conversations.find((conversation) => conversation.id === id)
  if (!parent) throw new Error('Conversation not found.')
  const workspace = workspaceForConversation(parent)
  const threadId = await startNativeThreadId(workspace)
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
  await conversationPersistence.hydrate()
  const data = await store.load()
  const parent = data.conversations.find((conversation) => conversation.id === conversationId)
  if (!parent) throw new Error('Conversation not found.')
  const plan = action === 'branch'
    ? planConversationBranch(parent, messageId, action)
    : action === 'checkpoint'
      ? planConversationCheckpoint(parent, messageId)
      : planConversationBranch(parent, messageId, action, promptOverride)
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
    branchSeed: action === 'regenerate' || plan.messages.length > 0,
    branchPointId: messageId,
  }
  data.conversations.unshift(conversation)
  data.settings.activeWorkspaceId = parent.workspaceId
  data.settings.activeConversationId = id
  await conversationPersistence.save(conversation)
  await store.save()
  await broadcast()
  return { conversation, prompt: plan.prompt, attachments: plan.attachments || [] }
}

async function branchFromMessage(conversationId: string, messageId: string): Promise<Conversation> {
  const { conversation } = await createMessageBranch(conversationId, messageId, 'branch')
  return conversation
}

async function createManualTaskCheckpoint(conversationId: string, label?: string): Promise<TaskCheckpoint> {
  await conversationPersistence.hydrate()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  if (!conversation) throw new Error('当前对话不存在。')
  if (isConversationBusy(conversationId)) throw new Error('请先停止当前任务，再保存检查点。')
  const message = [...conversation.messages].reverse().find((item) => item.role === 'assistant' || item.role === 'user')
  if (!message) throw new Error('空会话没有可保存的检查点。')
  const checkpoint = await createTaskCheckpoint(conversation, {
    messageId: message.id,
    kind: 'manual',
    label: label?.trim().slice(0, 80) || `手动检查点 · ${new Date().toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })}`,
    status: 'completed',
    runtimeId: conversation.runtimeId,
  })
  await persistCheckpointState(conversation)
  return checkpoint
}

async function branchFromTaskCheckpoint(conversationId: string, checkpointId: string): Promise<Conversation> {
  await conversationPersistence.hydrate()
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
  options: { restoreFiles?: boolean } = {},
): Promise<Conversation> {
  await conversationPersistence.hydrate()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  const checkpoint = conversation?.checkpoints?.find((item) => item.id === checkpointId)
  if (!conversation || !checkpoint) throw new Error('没有找到这个检查点。')
  if (isConversationBusy(conversationId)) throw new Error('请先停止当前任务，再从检查点继续。')
  if (options.restoreFiles) throw new Error('预览版只能从会话检查点继续，无法恢复工作区文件。')
  await checkpointHistory(conversation, checkpoint)
  const canContinueInPlace = !conversation.resumeUnavailable
    && isLatestConversationCheckpoint(conversation, checkpointId)
    && checkpoint.messageCount === conversation.messages.length
  const target = canContinueInPlace ? conversation : await branchFromTaskCheckpoint(conversationId, checkpointId)
  checkpoint.resumedAt = new Date().toISOString()
  checkpoint.updatedAt = checkpoint.resumedAt
  await persistCheckpointState(conversation)
  await startTurn(target, checkpointContinuationPrompt(checkpoint), [])
  return target
}

async function resendMessage(conversationId: string, messageId: string, text: string): Promise<void> {
  await conversationPersistence.hydrate()
  const data = await store.load()
  const conversation = data.conversations.find((item) => item.id === conversationId)
  if (!conversation) throw new Error('Conversation not found.')
  if (isConversationBusy(conversationId)) {
    throw new Error('请先停止当前任务，再编辑并重发消息。')
  }
  const plan = planConversationBranch(conversation, messageId, 'resend', text)
  const { prompt, attachments } = applyConversationResend(conversation, plan)
  if (!prompt && attachments.length === 0) throw new Error('Resent message cannot be empty.')
  await conversationPersistence.save(conversation)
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
  await conversationPersistence.hydrate()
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

async function settleWorkProcess(record: WorkRecord, code: number | null, signal: NodeJS.Signals | null): Promise<WorkRecord | null> {
  workProcesses.delete(record.id)
  const data = await store.load()
  const existing = data.works.find((item) => item.id === record.id)
  if (!existing) return null
  if (existing.activity !== 'working') return existing
  const work: WorkRecord = {
    ...existing,
    activity: 'idle',
    processNote: code === 0 ? undefined : `本地 Astra Work 进程已退出（${code ?? signal ?? 'unknown'}）。`,
  }
  data.works = data.works.map((item) => item.id === record.id ? work : item)
  await store.save()
  await broadcast()
  return await observeWork(work).catch(() => work)
}

async function observeWork(existing: WorkRecord): Promise<WorkRecord> {
  const data = store.getCurrent()
  const workspace = data.workspaces.find((item) => item.id === existing.workspaceId)
  if (!workspace) throw new Error('工作区不存在。')
  const work = await showAstraWork(executable, workspace.path, existing.id, workspace.id, existing)
  const current = data.works.find((item) => item.id === existing.id)
  if (current !== existing) return current || work
  data.works = data.works.map((item) => item.id === existing.id ? work : item)
  await store.save()
  await broadcast()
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
      onExit: (record, code, signal) => { void settleWorkProcess(record, code, signal).catch((error) => console.error('Work observation failed:', error)) },
    })
    trackWorkProcess(launched.record, launched.process)
    data.works = [launched.record, ...data.works.filter((item) => item.id !== launched.record.id)]
    await store.save()
    const record = launched.process.exitCode !== null || launched.process.signalCode !== null
      ? await settleWorkProcess(launched.record, launched.process.exitCode, launched.process.signalCode) || launched.record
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
  const operationKey = `work:${id}`
  if (workOperations.has(operationKey)) throw new Error('这个 Work 正在更新。')
  workOperations.add(operationKey)
  try {
    return await observeWork(existing)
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
      onExit: (record, code, signal) => { void settleWorkProcess(record, code, signal).catch((error) => console.error('Work observation failed:', error)) },
    })
    trackWorkProcess(launched.record, launched.process)
    data.works = data.works.map((item) => item.id === input.id ? launched.record : item)
    await store.save()
    const record = launched.process.exitCode !== null || launched.process.signalCode !== null
      ? await settleWorkProcess(launched.record, launched.process.exitCode, launched.process.signalCode) || launched.record
      : launched.record
    await broadcast()
    return record
  } finally {
    workOperations.delete(operationKey)
  }
}

function desktopCommands(): DesktopCommands {
  const browser = () => {
    if (!browserManager) throw new Error('桌面窗口尚未就绪。')
    return browserManager
  }
  const browserApi: DesktopCommands['browser'] = {
    open: (url) => browser().open(url),
    close: () => browser().close(),
    navigate: (url) => browser().navigate(url),
    back: () => browser().back(),
    forward: () => browser().forward(),
    reload: () => browser().reload(),
    stop: () => browser().stop(),
    resize: (bounds) => browser().resize(bounds),
  }
  return {
    getSnapshot: () => snapshot(),
    refreshSnapshot: broadcast,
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
      const original = data.workspaces[index]
      const updated = applyWorkspaceMetadata(original, input)
      data.workspaces[index] = updated
      data.workspaces = orderWorkspaces(data.workspaces)
      await store.save()
      if (updated.name !== original.name) {
        try {
          workspaceMemories().renameWorkspace(id, updated.name)
        } catch {
          console.warn('Could not update the workspace name in local conversation search.')
        }
      }
      await broadcast()
      return updated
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
        const tokenType = await authorizeAndSaveMcpOAuth(input, input.scope === 'project' ? activeWorkspace() : undefined,
          (id) => store.getCurrent().workspaces.find((workspace) => workspace.id === id), {
            openExternal: (url) => shell.openExternal(url),
            signal: controller.signal,
          })
        await capabilityEventStore().append({
          source: `MCP · ${input.name}`,
          action: 'OAuth 授权',
          status: 'success',
          detail: `OAuth ${tokenType} 授权已完成并保存。`,
        })
        return getCapabilityCenter()
      } catch (error) {
        await capabilityEventStore().append({ source: `MCP · ${input.name}`, action: 'OAuth 授权', status: 'failed', detail: errorText(error) })
        throw error
      } finally {
        if (oauthFlows.get(input.name) === controller) oauthFlows.delete(input.name)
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
        || workOperations.has(`start:${id}`)
        || data.works.some((work) => work.workspaceId === id && workProcesses.has(work.id))
      if (workspaceBusy) throw new Error('Stop the tasks in this project before removing it.')
      data.workspaces = data.workspaces.filter((item) => item.id !== id)
      const removedConversationIds = data.conversations.filter((item) => item.workspaceId === id).map((item) => item.id)
      data.conversations = data.conversations.filter((item) => item.workspaceId !== id)
      data.collaborationTasks = data.collaborationTasks.filter((task) => task.workspaceId !== id)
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
      await broadcast()
    },
    newConversation: () => createConversation(),
    getWorkspaceBriefing,
    getUsageSummary,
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
      await respondToApproval(entry.process, id, decision, async () => {
        if (entry.approval.scheduledRunId) {
          await scheduledTaskService?.clearApproval(id, decision === 'allow_once' ? 'allowed_once' : 'denied')
        }
      })
      approvals.delete(id)
      notificationCenter.dismiss(`approval:${id}`)
      void broadcast()
    },
    getAutomationState: async () => currentAutomationState(),
    takeoverAutomation: async () => requireDesktopDriver().takeover(),
    resumeAutomation: async () => requireDesktopDriver().resume(),
    stopAutomation: async () => requireDesktopDriver().stop(),
    startLogin: async () => {
      if (!executable || !version) throw new Error('请先安装或配置受支持的 Astra CLI，再重新检查。')
      void loginFlow.start(executable).catch(() => console.error('Failed to publish Astra login state.'))
      return auth
    },
    refreshAuth: async () => {
      const connection = await refreshCliConnection()
      await broadcast()
      return connection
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
    browser: browserApi,
  }
}

async function addWorkspace(workspacePath: string): Promise<Workspace> {
  const resolved = path.resolve(workspacePath)
  const name = workspaceName(resolved)
  const data = await store.load()
  if (data.restrictWorkspaces && !isAllowedWorkspacePath(resolved)) {
    throw new Error('此工作区不在 Astra Desktop 的保留列表中。')
  }
  await mkdir(resolved, { recursive: true })
  const existing = data.workspaces.find((item) => item.path === resolved)
  if (existing) {
    existing.available = true
    await store.save()
    return existing
  }
  const workspace: Workspace = { id: crypto.randomUUID(), path: resolved, name, available: true }
  data.workspaces.push(workspace)
  if (data.restrictWorkspaces) {
    const policy = applyWorkspacePolicy(data)
    data.workspaces = policy.workspaces
    data.conversations = policy.conversations
    data.settings = policy.settings
    if (policy.changed) await rebuildConversationSearch()
  }
  await store.save()
  return workspace
}

async function createWorkspace(name: string): Promise<Workspace> {
  const normalized = normalizeWorkspaceName(name)
  const root = path.join(app.getPath('userData'), 'workspaces')
  const data = await store.load()
  const resolved = path.resolve(root, normalized)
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
    if (policy.changed) await rebuildConversationSearch()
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
  const data = await store.load()
  if (data.works.some((work) => work.activity === 'working')) {
    data.works = data.works.map((work) => work.activity === 'working' ? { ...work, activity: 'idle' } : work)
    await store.save()
  }
  voiceInputService?.dispose()
  voiceInputService = new VoiceInputService({ packaged: app.isPackaged })
  voiceInputService.subscribe((state) => {
    window?.webContents.send('astra:voiceState', state)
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

function requireScheduledTaskService(): ScheduledTaskService {
  if (!scheduledTaskService) throw new Error('定时任务服务尚未就绪。')
  return scheduledTaskService
}

async function cancelScheduledRun(runId: string): Promise<ScheduledTaskRun> {
  const pending = scheduledCancellations.get(runId)
  if (pending) return pending
  const service = requireScheduledTaskService()
  const operation = (async () => {
    // A dispatched RPC may already be running. Wait for its ID before deciding how to cancel.
    const admission = scheduledAdmissions.get(runId)
    if (admission) await admission
    const run = service.listRuns().find((item) => item.id === runId)
    if (!run) throw new Error('定时任务运行不存在。')
    if (TERMINAL_SCHEDULED_STATUSES.has(run.status)) return run
    const active = run.conversationId ? activeTurns.get(run.conversationId) : undefined
    if (active?.scheduledRunId !== runId) return service.cancelRun(runId)
    if (!interruptedTurns.has(active.conversationId)) {
      await active.process.request('turn/interrupt', { threadId: active.threadId, turnId: active.turnId })
      if (activeTurns.get(active.conversationId) === active) interruptedTurns.add(active.conversationId)
    }
    return service.listRuns().find((item) => item.id === runId) ?? run
  })()
  scheduledCancellations.set(runId, operation)
  try {
    return await operation
  } finally {
    scheduledCancellations.delete(runId)
  }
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
    await rebuildConversationSearch()
    await startCollaborationServer().catch(() => undefined)
    desktopIpc.register(desktopCommands())
    await setupFeatureServices()
    await createWindow()
    notificationCenter.setPreferences((await store.load()).settings)
    notificationCenter.start()
    await ensureImportedResourcesActivated(
      codexImportRoot(),
      path.resolve(process.env.CODEX_HOME || path.join(os.homedir(), '.codex')),
    ).catch(() => undefined)
    await refreshCliConnection()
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
    loginFlow.stop()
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
    notificationCenter.destroy()
  })
  app.on('activate', () => {
    if (BrowserWindow.getAllWindows().length === 0) void createWindow()
  })
}
