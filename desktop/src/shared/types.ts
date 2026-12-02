import type { FileAttachmentKind } from '@shared/files'
import type { AutomationState } from '@shared/automation'
import type { ThemeMode, ThemePreset } from '@shared/appearance'

export type {
  AutomationMode,
  AutomationState,
  BrowserDownloadResult,
  BrowserPageContent,
  BrowserScreenshotResult,
  DesktopScreenshotResult,
} from '@shared/automation'

export const PERMISSION_MODES = ['prompt', 'accept_edits', 'plan', 'deny', 'auto', 'bypass'] as const
export type PermissionMode = (typeof PERMISSION_MODES)[number]
export const VISIBLE_PERMISSION_MODES = ['prompt', 'auto', 'bypass'] as const
export const WORKSPACE_COLORS = ['terracotta', 'blue', 'green', 'gold', 'purple', 'cyan', 'pink', 'slate'] as const
export type WorkspaceColor = (typeof WORKSPACE_COLORS)[number]
export const WORKSPACE_SHAPES = ['rounded', 'circle', 'square', 'diamond'] as const
export type WorkspaceShape = (typeof WORKSPACE_SHAPES)[number]
export const WORKSPACE_EMOJIS = ['📁', '🚀', '🎮', '📚', '🧪', '🤖', '💼', '🎨', '🛠️', '🌱', '🔬', '💡'] as const

export interface ModelInfo {
  name: string
  description: string
  contextWindow: number
  maxCompletionTokens: number
  reasoningEfforts: string[]
  active: boolean
}

export interface AuthInfo {
  signedIn: boolean
  summary: string
}

export interface Workspace {
  id: string
  path: string
  name: string
  available?: boolean
  managed?: boolean
  codexSourcePath?: string
  codexWorkspaceMode?: 'local' | 'worktree' | 'legacy' | 'history'
  retainEmpty?: boolean
  instructionsEnabled?: boolean
  nameCustomized?: boolean
  pinned?: boolean
  emoji?: string
  color?: WorkspaceColor
  shape?: WorkspaceShape
}

export type WorkspaceMetadataPatch = {
  name?: string
  pinned?: boolean
  instructionsEnabled?: boolean
  emoji?: string | null
  color?: WorkspaceColor
  shape?: WorkspaceShape
}

export interface WorkspaceInstructions {
  path: string
  workspacePath: string
  exists: boolean
  enabled: boolean
  content: string
}

export type MessageRole = 'user' | 'assistant' | 'system'
export type ToolStatus = 'running' | 'completed' | 'failed'
export type RunStepKind = 'thinking' | 'read' | 'search' | 'command' | 'edit' | 'web' | 'tool' | 'message' | 'subagent'
export type SubagentStatus = 'running' | 'completed' | 'failed' | 'stopped'

export interface RunStep {
  id: string
  kind: RunStepKind
  title: string
  detail?: string
  status: ToolStatus
  startedAt: string
  completedAt?: string
  durationMs?: number
  toolName?: string
  subagentConversationId?: string
}

export interface ToolCall {
  id: string
  name: string
  description: string
  status: ToolStatus
  durationMs?: number
}

export type ChatMessage = {
  id: string
  role: MessageRole
  text: string
  createdAt: string
  status?: 'streaming' | 'queued' | 'completed' | 'failed' | 'interrupted'
  tools: ToolCall[]
  steps?: RunStep[]
  usage?: TokenUsage
  model?: string
  collaborationTaskId?: string
  continuationOfTaskId?: string
  changes?: WorkspaceChangeSet
  checkpointIds?: string[]
  attachments?: FileAttachment[]
}

export type TokenUsage = {
  input: number
  output: number
}

export type ConversationContextState = {
  contextWindow: number
  effectiveInputLimit: number
  usedTokens?: number
  estimatedInputTokens?: number
  estimatedCacheEligibleTokens?: number
  tokenPressure?: number
  compactionTier?: string
  compressionTriggered?: boolean
  measuredAt?: string
  lastCompactedAt?: string
  updatedAt: string
  includedFiles: string[]
}

// --------------------------- Chat attachments ------------

/** A renderer-side file waiting to be persisted by the main process. */
export type FileAttachmentInput = {
  name: string
  mimeType: string
  size: number
  dataUrl: string
}

/** An app-owned file attachment displayed in a persisted chat message. */
export type FileAttachment = {
  id: string
  name: string
  mimeType: string
  size: number
  path: string
  kind: FileAttachmentKind
  url?: string
  extractedText?: string
  imageLabels?: string[]
  pageCount?: number
}

// --------------------------- Embedded browser ------------

/** Current navigation state for the isolated Electron browser panel. */
export type BrowserSnapshot = {
  url: string
  title: string
  loading: boolean
  canGoBack: boolean
  canGoForward: boolean
  error: string
}

/** Browser viewport bounds relative to the desktop window content area. */
export type BrowserBounds = {
  x: number
  y: number
  width: number
  height: number
}

export type ConversationSource = 'astra' | 'codex'

export const WORKSPACE_MEMORY_KINDS = ['preference', 'convention', 'verification', 'decision'] as const
export type WorkspaceMemoryKind = (typeof WORKSPACE_MEMORY_KINDS)[number]
export type WorkspaceMemoryStatus = 'candidate' | 'confirmed'

export interface WorkspaceMemory {
  id: string
  workspaceId: string
  kind: WorkspaceMemoryKind
  content: string
  status: WorkspaceMemoryStatus
  enabled: boolean
  sourceConversationId?: string
  sourceMessageId?: string
  createdAt: string
  updatedAt: string
}

export type WorkspaceMemoryPatch = {
  kind?: WorkspaceMemoryKind
  content?: string
  enabled?: boolean
}

export interface ConversationReference {
  conversationId: string
  workspaceId: string
  workspaceName: string
  title: string
  sourceUpdatedAt: string
  referencedAt: string
  summary: string
}

export type CollaborationTaskStatus = 'queued' | 'running' | 'completed' | 'failed' | 'interrupted'

export interface CollaborationTask {
  id: string
  originConversationId: string
  targetConversationId: string
  workspaceId: string
  instruction: string
  status: CollaborationTaskStatus
  depth: number
  createdAt: string
  updatedAt: string
  result?: string
  error?: string
  retryOf?: string
}

export interface CollaborationServiceStatus {
  state: 'starting' | 'running' | 'error'
  detail: string
  updatedAt: string
}

export interface ConversationSearchResult {
  conversationId: string
  workspaceId: string
  workspaceName: string
  title: string
  updatedAt: string
  snippet: string
  archived: boolean
}

export interface AstraHistoryItem {
  id: string
  sourcePath: string
  title: string
  preview: string
  createdAt: string
  updatedAt: string
  messageCount: number
  status: 'new' | 'update' | 'running'
}

export interface WorkspaceChange {
  status: string
  path: string
}

export interface WorkspaceFileChange {
  status: 'added' | 'modified' | 'deleted' | 'renamed'
  path: string
  previousPath?: string
  additions: number
  deletions: number
}

export interface WorkspaceChangeSet {
  id: string
  messageId: string
  workspaceId: string
  createdAt: string
  baselineTree: string
  baselineIndexTree: string
  baselineWorkspaceIndexTree: string
  afterTree: string
  afterIndexTree: string
  afterWorkspaceIndexTree: string
  files: WorkspaceFileChange[]
  fileCount: number
  additions: number
  deletions: number
  patchPath: string
  unavailableReason?: string
  undoUnavailableReason?: string
  undoneAt?: string
}

export type TaskCheckpointKind = 'turn_started' | 'step_completed' | 'turn_completed' | 'turn_failed' | 'turn_interrupted' | 'manual'
export type TaskCheckpointStatus = 'running' | 'completed' | 'failed' | 'interrupted'

export type TaskCheckpointWorkspaceTree = {
  repoRoot: string
  workspaceRelative: string
  worktreeTree: string
  indexTree: string | null
  workspaceIndexTree: string | null
}

export interface TaskCheckpoint {
  id: string
  conversationId: string
  messageId: string
  stepId?: string
  kind: TaskCheckpointKind
  label: string
  status: TaskCheckpointStatus
  createdAt: string
  updatedAt: string
  messageCount: number
  runtimeId?: string
  messageSnapshotPath?: string
  messageSnapshot?: ChatMessage
  workspaceTree?: TaskCheckpointWorkspaceTree
  fileCount?: number
  additions?: number
  deletions?: number
  unavailableReason?: string
  resumedAt?: string
  branchConversationId?: string
}

export type TaskCheckpointResumeOptions = {
  restoreFiles?: boolean
  confirmRestore?: boolean
}

export type WorkStatus = 'running' | 'waiting' | 'paused' | 'ready_for_review' | 'completed' | 'failed' | 'blocked' | 'unknown'
export type WorkActivity = 'working' | 'waiting' | 'paused' | 'idle' | 'unknown'
export type WorkTaskStatus = 'pending' | 'running' | 'paused' | 'completed' | 'failed' | 'blocked' | 'cancelled' | 'unknown'

export interface WorkTask {
  id: string
  title: string
  status: WorkTaskStatus
  detail?: string
  dependsOn?: string[]
}

export interface WorkArtifact {
  id: string
  name: string
  path?: string
  kind?: string
  createdAt?: string
}

export interface WorkRecord {
  id: string
  workspaceId: string
  goal: string
  doneWhen: string[]
  status: WorkStatus
  activity?: WorkActivity
  deliveryStatus?: string
  summary?: string
  branch?: string
  branchId?: string
  totalCriteria?: number
  satisfiedCriteria?: number
  tasks: WorkTask[]
  artifacts: WorkArtifact[]
  error?: string
  createdAt: string
  updatedAt: string
  lastSyncedAt?: string
}

export interface WorkStartInput {
  workspaceId?: string
  goal: string
  doneWhen: string[]
}

export interface WorkContinueInput {
  id: string
  message: string
}

export type ScheduledTaskPermissionMode = 'plan' | 'deny' | 'prompt' | 'auto'

export type ScheduledTaskSchedule =
  | { kind: 'daily'; time: string }
  | { kind: 'weekly'; dayOfWeek: number; time: string }
  | { kind: 'interval'; everyMinutes: number; anchorAt: string }

export type ScheduledTaskRunStatus =
  | 'queued'
  | 'running'
  | 'waiting_approval'
  | 'completed'
  | 'failed'
  | 'interrupted'
  | 'skipped'

export type ScheduledTaskRunTrigger = 'scheduled' | 'catch_up' | 'manual'

export interface ScheduledTask {
  id: string
  name: string
  prompt: string
  workspaceId: string
  model: string
  reasoningEffort?: string
  permissionMode: ScheduledTaskPermissionMode
  schedule: ScheduledTaskSchedule
  enabled: boolean
  nextRunAt: string
  createdAt: string
  updatedAt: string
  lastRunAt?: string
  lastError?: string
}

export interface ScheduledTaskRun {
  id: string
  taskId: string
  workspaceId: string
  model: string
  reasoningEffort?: string
  permissionMode: ScheduledTaskPermissionMode
  trigger: ScheduledTaskRunTrigger
  scheduledFor?: string
  status: ScheduledTaskRunStatus
  createdAt: string
  startedAt?: string
  finishedAt?: string
  conversationId?: string
  summary?: string
  error?: string
  missedCount?: number
  approvalOutcome?: 'allowed_once' | 'denied' | 'timed_out'
}

export interface ScheduledTaskInput {
  name: string
  prompt: string
  workspaceId: string
  model: string
  reasoningEffort?: string
  permissionMode: ScheduledTaskPermissionMode
  schedule: ScheduledTaskSchedule
  enabled?: boolean
}

export type ScheduledTaskPatch = Partial<Omit<ScheduledTaskInput, 'workspaceId'>> & {
  workspaceId?: string
}

export type VoiceInputStatus = 'idle' | 'requesting' | 'recording' | 'transcribing' | 'error'
export type VoiceInputLocale = 'zh-CN' | 'en-US'
export type VoicePermissionStatus = 'unknown' | 'granted' | 'denied' | 'notDetermined' | 'restricted' | 'unavailable'
export type VoiceDictationStatus = 'unknown' | 'enabled' | 'disabled'

export interface VoicePermissionSnapshot {
  supported: boolean
  microphone: VoicePermissionStatus
  speech: VoicePermissionStatus
  dictation: VoiceDictationStatus
  ready: boolean
  error?: string
}

export interface VoiceInputState {
  status: VoiceInputStatus
  locale: VoiceInputLocale
  elapsedMs: number
  error?: string
  code?: string
}

export interface VoiceInputResult {
  text: string
  durationMs: number
}

export interface ProjectKnowledge {
  checkedAt: string
  isGit: boolean
  branch?: string
  changes: WorkspaceChange[]
  changeCount: number
  changesTruncated: boolean
  diffStat: string
  topLevelEntries: string[]
  entriesTruncated: boolean
  testCommands: string[]
  error?: string
}

export interface WorkspaceBriefingItem {
  conversationId: string
  title: string
  summary: string
  updatedAt: string
}

export interface WorkspaceBriefing {
  workspaceId: string
  workspaceName: string
  workspacePath: string
  generatedAt: string
  memories: WorkspaceMemory[]
  recentCompleted: WorkspaceBriefingItem[]
  unresolved: WorkspaceBriefingItem[]
  project: ProjectKnowledge
}

export type SubagentMetadata = {
  name: string
  description: string
  status: SubagentStatus
  stepId: string
  runId?: string
  parentRunId?: string
  result?: string
  error?: string
}

export type DocumentPreview = {
  name: string
  path: string
  content: string
  kind: 'markdown' | 'text'
  truncated: boolean
}

export type DocumentOpenTarget = 'default' | 'preview' | 'choose'

export interface Conversation {
  id: string
  workspaceId: string
  title: string
  titleOverride?: string
  model: string
  messages: ChatMessage[]
  messageCount?: number
  preview?: string
  collaborationNoticeIds?: string[]
  createdAt: string
  updatedAt: string
  source?: ConversationSource
  sourcePath?: string
  astraSnapshotPath?: string
  runtimeId?: string
  context?: ConversationContextState
  contextSeeded?: boolean
  workspaceContextSeeded?: boolean
  references?: ConversationReference[]
  referencesSeeded?: boolean
  resumeUnavailable?: boolean
  pinnedGlobal?: boolean
  pinnedWorkspace?: boolean
  groupName?: string
  unread?: boolean
  archivedAt?: string
  sideTask?: boolean
  parentId?: string
  branchSeed?: boolean
  branchPointId?: string
  checkpoints?: TaskCheckpoint[]
  subagent?: SubagentMetadata
  scheduledTaskId?: string
  scheduledRunId?: string
}

export type ConversationMetadataPatch = {
  title?: string
  pinnedGlobal?: boolean
  pinnedWorkspace?: boolean
  groupName?: string | null
  unread?: boolean
  archivedAt?: string | null
}

export type McpScope = 'user' | 'project'

export interface McpToolInfo {
  name: string
  description: string
}

export interface McpServerInfo {
  name: string
  scope: McpScope
  transport: 'stdio' | 'http' | 'sse' | 'ws'
  enabled: boolean
  credentialsConfigured: boolean
  configurationRequired?: boolean
  editableConfig: string
}

export interface McpServerInput {
  name: string
  scope: McpScope
  config: string
  enabled: boolean
}

export type McpCredentialKind = 'env' | 'header' | 'auth_token'

export interface McpCredentialConfigurationInput extends McpServerInput {
  credential: {
    kind: McpCredentialKind
    name: string
    value: string
    prefix?: string
  }
}

export interface McpOAuthConfigurationInput extends McpServerInput {
  oauth: {
    authorizationUrl: string
    tokenUrl: string
    clientId: string
    clientSecret?: string
    scope?: string
  }
}

export interface ExternalCapabilities {
  shell: boolean
  fileEditing: boolean
  browserControl: boolean
  guiAutomation: boolean
  wechatCli: boolean
  wechatMcp: boolean
  mcpServers: McpServerInfo[]
}

export interface McpTestResult {
  ok: boolean
  detail: string
  tools: McpToolInfo[]
  checkedAt: string
}

export interface SkillInfo {
  id: string
  name: string
  version: string
  source: string
  status: string
  description: string
}

export interface CodexResourceActivation {
  skills: { total: number; activated: number; conflicts: string[] }
  mcpServers: { total: number; activated: number; pending: string[]; conflicts: string[] }
  plugins: { total: number; builtinEquivalent: number; unsupported: number; ready?: number; needsSetup?: number; partial?: number }
  automations: { total: number; schedulable: number }
  warnings: string[]
}

export interface PluginCompatibilityCheck {
  capability: 'package' | 'skills' | 'mcp' | 'hooks' | 'apps' | 'browser' | 'desktop'
  status: 'ready' | 'needs_setup' | 'builtin' | 'unsupported'
  detail: string
}

export interface ImportedPluginInfo {
  id: string
  enabled: boolean
  status: 'ready' | 'needs_setup' | 'partial' | 'builtin_equivalent' | 'unsupported'
  detail: string
  version?: string
  checks?: PluginCompatibilityCheck[]
}

export interface ImportedAutomationInfo {
  id: string
  name: string
  schedule: string
  sourceStatus: string
  detail: string
}

export type CapabilityEventStatus = 'success' | 'failed' | 'running'

export interface CapabilityOperationEvent {
  id: string
  source: string
  action: string
  status: CapabilityEventStatus
  detail: string
  createdAt: string
}

export interface CapabilityAuditEvent {
  id: string
  summary: string
  createdAt: string
}

export interface CapabilityCallLog {
  id: string
  source: string
  tool: string
  conversationId: string
  conversationTitle: string
  status: ToolStatus
  startedAt: string
  completedAt?: string
  durationMs?: number
  failureReason?: string
}

export interface CapabilityCenterSnapshot {
  loadedAt: string
  collaborationService: CollaborationServiceStatus
  mcpServers: McpServerInfo[]
  skills: SkillInfo[]
  importedPlugins: ImportedPluginInfo[]
  importedAutomations: ImportedAutomationInfo[]
  resourceActivation?: CodexResourceActivation
  callLogs: CapabilityCallLog[]
  operationLogs: CapabilityOperationEvent[]
  permissionAudit: CapabilityAuditEvent[]
  mcpError?: string
  skillError?: string
  auditError?: string
  resourceError?: string
}

export interface CodexDetection {
  available: boolean
  conversations: number
  allowedConversations: number
  fullConversations: number
  metadataOnlyConversations: number
  workspaces: number
  allowedWorkspaces: number
  automations: number
  memories: number
  skills: number
  mcpServers: number
  plugins: number
  unavailableWorkspaces: number
  workspaceItems: Array<{ path: string; name: string; conversations: number; available: boolean }>
}

export interface CodexImportSummary {
  importedAt: string
  conversations: number
  fullConversations: number
  metadataOnlyConversations: number
  workspaces: number
  automations: number
  memories: number
  skills: number
  mcpServers: number
  plugins: number
  unavailableWorkspaces: number
  resources?: CodexResourceActivation
}

export interface CodexImportOptions {
  includeArchived?: boolean
  includeConversations?: boolean
  includeWorkspaces?: boolean
  selectedWorkspaces?: string[]
  resources?: Partial<Record<'automations' | 'memories' | 'skills' | 'mcpServers' | 'plugins', boolean>>
}

export interface CodexImportResult extends CodexImportSummary {
  imported: number
  updated: number
  unchanged: number
  failed: number
}

export interface CodexImportResetResult {
  removedWorkspaces: number
  removedConversations: number
  worktreeWarnings: string[]
}

export type CodexImportProgressPhase = 'preparing' | 'conversations' | 'workspaces' | 'resources' | 'saving' | 'finalizing' | 'completed'

export interface CodexImportProgress {
  phase: CodexImportProgressPhase
  current: number
  total?: number
  phaseCurrent?: number
  phaseTotal?: number
  startedAt: string
}

export interface Approval {
  id: string
  conversationId: string
  threadId: string
  turnId: string
  tool: string
  header: string
  detail?: string
  reason: string
  args: unknown
  scheduledTaskId?: string
  scheduledRunId?: string
}

export type DesktopNotificationKind = 'completed' | 'failed' | 'approval' | 'collaboration'

export interface NotificationTarget {
  conversationId: string
  messageId?: string
  approvalId?: string
  scheduledTaskId?: string
  scheduledRunId?: string
}

export interface DesktopNotificationItem extends NotificationTarget {
  id: string
  kind: DesktopNotificationKind
  title: string
  body: string
  createdAt: string
}

export interface DesktopNotificationSnapshot {
  unreadCount: number
  items: DesktopNotificationItem[]
}

export interface AstraEvent {
  conversationId: string
  method: string
  params: Record<string, unknown>
  messageDelta?: MessageStreamDelta & { revision: number }
}

export interface MessageStreamDelta {
  messageId: string
  updatedAt: string
  offset: number
  text: string
  stepId?: string
  steps?: RunStep[]
}

export type DocumentsAccessStatus = 'unknown' | 'granted' | 'denied' | 'unavailable'

export interface FileAccessSnapshot {
  supported: boolean
  documents: DocumentsAccessStatus
  showGuide: boolean
}

export type UpdatePhase = 'idle' | 'checking' | 'available' | 'downloading' | 'downloaded' | 'installing' | 'up-to-date' | 'unconfigured' | 'unsupported' | 'error'

export interface UpdateProgressSnapshot {
  percent: number
  bytesPerSecond: number
  transferred: number
  total: number
}

export interface UpdateSnapshot {
  phase: UpdatePhase
  currentVersion: string
  availableVersion?: string
  releaseNotes?: string
  progress?: UpdateProgressSnapshot
  checkedAt?: string
  error?: string
  feedConfigured: boolean
  canDownload: boolean
  canInstall: boolean
}

export interface DesktopSnapshot {
  auth: AuthInfo
  collaborationTasks?: CollaborationTask[]
  build?: {
    commit: string
    time: string
    appVersion: string
  }
  astraVersion: string
  astraPath: string
  models: ModelInfo[]
  workspaces: Workspace[]
  conversations: Conversation[]
  subagents: Conversation[]
  works?: WorkRecord[]
  scheduledTasks?: ScheduledTask[]
  scheduledRuns?: ScheduledTaskRun[]
  voice?: VoiceInputState
  update?: UpdateSnapshot
  runningConversationIds: string[]
  quietConversationIds?: string[]
  revision?: number
  approvals: Approval[]
  notifications: DesktopNotificationSnapshot
  automation: AutomationState
  codexImport: CodexImportSummary | null
  fileAccess: FileAccessSnapshot
  settings: {
    model: string
    reasoningEffort?: string
    permissionMode: PermissionMode
    themePreset?: ThemePreset
    themeMode?: ThemeMode
    activeWorkspaceId: string
    activeConversationId: string | null
    notificationsEnabled?: boolean
    notificationDoNotDisturb?: boolean
    updateFeedUrl?: string
  }
}

export type DesktopApi = {
  getSnapshot(): Promise<DesktopSnapshot>
  refreshSnapshot(): Promise<void>
  requestDocumentsAccess(): Promise<FileAccessSnapshot>
  openFileAccessSettings(): Promise<void>
  dismissFileAccessGuide(): Promise<FileAccessSnapshot>
  startVoiceInput(locale?: VoiceInputLocale): Promise<VoiceInputState>
  stopVoiceInput(): Promise<VoiceInputResult>
  cancelVoiceInput(): Promise<void>
  getVoiceInputState(): Promise<VoiceInputState>
  checkVoicePermissions(): Promise<VoicePermissionSnapshot>
  requestVoicePermissions(): Promise<VoicePermissionSnapshot>
  openVoicePrivacySettings(section: 'microphone' | 'speech' | 'dictation'): Promise<void>
  checkForUpdates(): Promise<UpdateSnapshot>
  downloadUpdate(): Promise<UpdateSnapshot>
  installUpdate(): Promise<void>
  onUpdateState(listener: (state: UpdateSnapshot) => void): () => void
  chooseWorkspace(): Promise<Workspace | null>
  addWorkspace(path: string): Promise<Workspace>
  createWorkspace(name: string): Promise<Workspace>
  updateWorkspace(id: string, input: WorkspaceMetadataPatch): Promise<Workspace>
  getWorkspaceInstructions(id: string): Promise<WorkspaceInstructions>
  saveWorkspaceInstructions(id: string, input: { content?: string; enabled?: boolean }): Promise<WorkspaceInstructions>
  archiveWorkspace(id: string): Promise<number>
  getExternalCapabilities(): Promise<ExternalCapabilities>
  getCapabilityCenter(): Promise<CapabilityCenterSnapshot>
  retryCollaborationService(): Promise<CapabilityCenterSnapshot>
  configureWechatMcp(token: string): Promise<ExternalCapabilities>
  saveMcpServer(input: McpServerInput): Promise<CapabilityCenterSnapshot>
  configureMcpCredential(input: McpCredentialConfigurationInput): Promise<CapabilityCenterSnapshot>
  startMcpOAuth(input: McpOAuthConfigurationInput): Promise<CapabilityCenterSnapshot>
  cancelMcpOAuth(name: string): Promise<void>
  setMcpServerEnabled(name: string, scope: McpScope, enabled: boolean): Promise<CapabilityCenterSnapshot>
  testMcpServer(name: string, scope: McpScope): Promise<McpTestResult>
  removeMcpServer(name: string, scope: 'user' | 'project'): Promise<ExternalCapabilities>
  removeWorkspace(id: string): Promise<void>
  activateWorkspace(id: string): Promise<void>
  updateSettings(input: Partial<DesktopSnapshot['settings']>): Promise<void>
  newConversation(): Promise<Conversation>
  getWorkspaceBriefing(workspaceId?: string): Promise<WorkspaceBriefing>
  startWork(input: WorkStartInput): Promise<WorkRecord>
  refreshWork(id: string): Promise<WorkRecord>
  continueWork(input: WorkContinueInput): Promise<WorkRecord>
  createScheduledTask(input: ScheduledTaskInput): Promise<ScheduledTask>
  updateScheduledTask(id: string, patch: ScheduledTaskPatch): Promise<ScheduledTask>
  setScheduledTaskEnabled(id: string, enabled: boolean): Promise<ScheduledTask>
  deleteScheduledTask(id: string): Promise<void>
  runScheduledTaskNow(id: string): Promise<ScheduledTaskRun>
  cancelScheduledRun(runId: string): Promise<ScheduledTaskRun>
  listWorkspaceMemories(workspaceId?: string): Promise<WorkspaceMemory[]>
  createWorkspaceMemory(workspaceId: string, kind: WorkspaceMemoryKind, content: string): Promise<WorkspaceMemory>
  updateWorkspaceMemory(id: string, patch: WorkspaceMemoryPatch): Promise<WorkspaceMemory>
  confirmWorkspaceMemory(id: string): Promise<WorkspaceMemory>
  deleteWorkspaceMemory(id: string): Promise<void>
  clearWorkspaceMemories(workspaceId: string): Promise<number>
  searchConversations(query: string, allWorkspaces?: boolean): Promise<ConversationSearchResult[]>
  referenceConversations(ids: string[]): Promise<Conversation>
  attachConversationReferences(conversationId: string, ids: string[]): Promise<Conversation>
  dispatchConversationInstruction(originConversationId: string, targetConversationId: string, instruction: string): Promise<CollaborationTask>
  cancelCollaborationTask(taskId: string): Promise<CollaborationTask>
  retryCollaborationTask(taskId: string): Promise<CollaborationTask>
  continueCollaborationTask(taskId: string): Promise<Conversation>
  listAstraHistory(): Promise<AstraHistoryItem[]>
  importHistory(sourcePaths: string[]): Promise<{ imported: number; updated: number }>
  importCodex(options?: CodexImportOptions): Promise<CodexImportResult>
  resetCodexImport(): Promise<CodexImportResetResult>
  detectCodex(options?: CodexImportOptions): Promise<CodexDetection>
  openCodexImport(): Promise<void>
  selectConversation(id: string): Promise<void>
  openNotification(id: string): Promise<void>
  markAllNotificationsRead(): Promise<void>
  updateConversationMetadata(ids: string[], patch: ConversationMetadataPatch): Promise<void>
  deleteConversations(ids: string[]): Promise<void>
  deleteConversation(id: string): Promise<void>
  startSideTask(id: string): Promise<Conversation>
  compactConversation(id: string): Promise<void>
  createTaskCheckpoint(conversationId: string, label?: string): Promise<TaskCheckpoint>
  resumeTaskCheckpoint(conversationId: string, checkpointId: string, options?: TaskCheckpointResumeOptions): Promise<Conversation>
  branchFromTaskCheckpoint(conversationId: string, checkpointId: string): Promise<Conversation>
  branchFromMessage(conversationId: string, messageId: string): Promise<Conversation>
  resendMessage(conversationId: string, messageId: string, text: string): Promise<void>
  regenerateMessage(conversationId: string, messageId: string): Promise<void>
  sendMessage(text: string, files?: FileAttachmentInput[]): Promise<void>
  updateQueuedMessage(conversationId: string, messageId: string, text: string): Promise<void>
  cancelQueuedMessage(conversationId: string, messageId: string): Promise<void>
  flushQueuedMessages(conversationId: string): Promise<void>
  openAttachment(path: string): Promise<void>
  openExternal(url: string): Promise<void>
  readDocument(path: string): Promise<DocumentPreview>
  openDocument(path: string, target?: DocumentOpenTarget): Promise<void>
  saveDocumentAs(path: string): Promise<string | null>
  readDocumentContent(path: string): Promise<string>
  revealDocument(path: string): Promise<void>
  writeClipboard(text: string): Promise<void>
  exportConversation(id: string, format: 'markdown' | 'json'): Promise<string | null>
  reviewConversationChanges(conversationId: string, messageId: string): Promise<{ patch: string }>
  undoConversationChanges(conversationId: string, messageId: string): Promise<WorkspaceChangeSet>
  restoreConversationCheckpoint(conversationId: string, messageId: string): Promise<Conversation>
  interrupt(): Promise<void>
  respondApproval(id: string, decision: 'allow_once' | 'always' | 'deny'): Promise<void>
  getAutomationState(): Promise<AutomationState>
  takeoverAutomation(): Promise<AutomationState>
  resumeAutomation(): Promise<AutomationState>
  stopAutomation(): Promise<AutomationState>
  refreshAuth(): Promise<AuthInfo>
  openWorkspace(id?: string): Promise<void>
  browser: {
    open(url?: string): Promise<BrowserSnapshot>
    close(): Promise<void>
    navigate(url: string): Promise<BrowserSnapshot>
    back(): Promise<void>
    forward(): Promise<void>
    reload(): Promise<void>
    stop(): Promise<void>
    resize(bounds: BrowserBounds): Promise<void>
  }
  onEvent(listener: (event: AstraEvent) => void): () => void
  onRunningChange(listener: (runningConversationIds: string[]) => void): () => void
  onApproval(listener: (approval: Approval) => void): () => void
  onNotificationNavigate(listener: (target: NotificationTarget) => void): () => void
  onSnapshot(listener: (snapshot: DesktopSnapshot) => void): () => void
  onBrowserState(listener: (state: BrowserSnapshot) => void): () => void
  onAutomationState(listener: (state: AutomationState) => void): () => void
  onVoiceState(listener: (state: VoiceInputState) => void): () => void
  onCodexImportProgress(listener: (progress: CodexImportProgress) => void): () => void
}
