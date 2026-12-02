import { app } from 'electron'
import { createReadStream } from 'node:fs'
import { access, copyFile, lstat, mkdir, readFile, readdir, rename, rm, stat, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { createInterface } from 'node:readline'
import { DatabaseSync } from 'node:sqlite'
import TOML from '@iarna/toml'
import type { ChatMessage, CodexDetection, CodexImportOptions, CodexImportProgress, CodexImportProgressPhase, CodexImportResult, CodexImportSummary, Conversation, DesktopSnapshot, Workspace } from '@shared/types'
import { parseCodexJournal } from './codex-journal'
import { readCodexHistoryFingerprint, readCodexHistoryThread } from './codex-history'
import { isCodexWorkspace, prepareCodexWorkspace, removeAllCodexWorkspaces } from './codex-workspace'
import { applyWorkspacePolicy, isAllowedWorkspacePath, workspaceName } from './workspace-policy'
import { activateImportedResources, importCodexWorkspaceSkills } from './imported-resources'

interface CodexThread {
  id: string
  title: string
  cwd: string
  model: string
  createdAt: string
  updatedAt: string
  rolloutPath: string
  archived: boolean
  firstUserMessage: string
  preview: string
}

interface ConversationSnapshot {
  source: 'codex'
  sourceId: string
  workspacePath: string
  title: string
  model: string
  createdAt: string
  updatedAt: string
  messages: ChatMessage[]
  metadataOnly?: boolean
}

interface SnapshotIndexEntry {
  id: string
  workspacePath: string
  codexSourcePath?: string
  title: string
  model: string
  createdAt: string
  updatedAt: string
  snapshotPath: string
  metadataOnly: boolean
  continued?: boolean
  astraSnapshotPath?: string
  runtimeId?: string
  contextSeeded?: boolean
}

interface ImportManifest {
  version: 1
  importedAt: string
  threads: Record<string, { size: number; mtimeMs: number; missing?: boolean; historyFingerprint?: string }>
}

interface ImportCounts {
  automations: number
  memories: number
  skills: number
  mcpServers: number
  plugins: number
}

type CodexImportData = {
  workspaces: Workspace[]
  conversations: Conversation[]
  codexImport: CodexImportSummary | null
  restrictWorkspaces?: boolean
  deletedConversationIds?: string[]
  settings?: DesktopSnapshot['settings']
}

export function codexImportRoot(): string {
  return path.join(app.getPath('userData'), 'imports', 'codex')
}

export async function resetCodexImportFiles(): Promise<string[]> {
  const failures = await removeAllCodexWorkspaces()
  await rm(codexImportRoot(), { recursive: true, force: true })
  await mkdir(codexImportRoot(), { recursive: true })
  const userData = app.getPath('userData')
  for (const entry of await readdir(userData, { withFileTypes: true }).catch(() => [])) {
    if (!entry.isFile() || !/^workspace-archive(?:-\d+)?\.json$/.test(entry.name)) continue
    const filePath = path.join(userData, entry.name)
    try {
      const archived = JSON.parse(await readFile(filePath, 'utf8')) as { workspaces?: Workspace[]; conversations?: Conversation[] }
      const importedWorkspaceIds = new Set((archived.workspaces || [])
        .filter(isCodexWorkspace)
        .map((workspace) => workspace.id))
      const workspaces = (archived.workspaces || []).filter((workspace) => !importedWorkspaceIds.has(workspace.id))
      const conversations = (archived.conversations || []).filter((conversation) => conversation.source !== 'codex' && !importedWorkspaceIds.has(conversation.workspaceId))
      if (workspaces.length === 0 && conversations.length === 0) await rm(filePath, { force: true })
      else await writeJson(filePath, { ...archived, workspaces, conversations })
    } catch {
      // An unrelated or older archive must not be removed when its ownership is unclear.
    }
  }
  return failures
}

export function isCodexImportConversationPath(filePath: string): boolean {
  const root = path.join(codexImportRoot(), 'conversations')
  const resolved = path.resolve(filePath)
  return path.dirname(resolved) === root && isInside(root, resolved)
}

async function withCodexDatabase<T>(sourcePath: string, read: (database: DatabaseSync) => T): Promise<T> {
  const directory = path.join(app.getPath('userData'), 'tmp', 'codex-sqlite', crypto.randomUUID())
  const databasePath = path.join(directory, path.basename(sourcePath))
  await mkdir(directory, { recursive: true })
  try {
    await copyFile(sourcePath, databasePath)
    const walPath = `${sourcePath}-wal`
    if (await fileExists(walPath)) await copyFile(walPath, `${databasePath}-wal`)
    const database = new DatabaseSync(databasePath, { readOnly: true })
    try {
      return read(database)
    } finally {
      database.close()
    }
  } finally {
    await rm(directory, { recursive: true, force: true })
  }
}

export function isArchivedCodexRollout(codexHome: string, rolloutPath: string): boolean {
  return isInside(path.join(codexHome, 'archived_sessions'), path.resolve(codexHome, rolloutPath))
}

export async function detectCodexResources(restrictWorkspaces = false, includeArchived = false): Promise<CodexDetection> {
  const codexHome = path.resolve(process.env.CODEX_HOME || path.join(os.homedir(), '.codex'))
  const empty: CodexDetection = {
    available: false,
    conversations: 0,
    allowedConversations: 0,
    fullConversations: 0,
    metadataOnlyConversations: 0,
    workspaces: 0,
    allowedWorkspaces: 0,
    automations: 0,
    memories: 0,
    skills: 0,
    mcpServers: 0,
    plugins: 0,
    unavailableWorkspaces: 0,
    workspaceItems: [],
  }
  if (!await fileExists(path.join(codexHome, 'state_5.sqlite'))) return empty
  const historyPath = path.join(codexHome, 'thread_history_1.sqlite')
  const history = await readCodexHistoryFingerprint(historyPath)
  const historyIds = new Set(history.keys())
  let conversations = 0
  let allowedConversations = 0
  let workspacePaths: string[] = []
  let rolloutPaths: string[] = []
  let rolloutThreadIds: string[] = []
  let historyConversations = 0
  const workspaceConversationCounts = new Map<string, number>()
  await withCodexDatabase(path.join(codexHome, 'state_5.sqlite'), (database) => {
    const rows = database.prepare('select cwd, rollout_path, archived, id from threads').all() as unknown as Array<{ cwd: unknown; rollout_path: unknown; archived?: unknown; id: unknown }>
    const activeRows = rows.filter((row) => {
      if (includeArchived) return true
      const rolloutPath = stringValue(row.rollout_path)
      return row.archived !== 1 && row.archived !== true && (!rolloutPath || !isArchivedCodexRollout(codexHome, rolloutPath))
    })
    const cwds = activeRows.map((row) => stringValue(row.cwd)).filter((value): value is string => Boolean(value))
    for (const cwd of cwds) {
      const resolved = path.resolve(cwd)
      workspaceConversationCounts.set(resolved, (workspaceConversationCounts.get(resolved) || 0) + 1)
    }
    conversations = activeRows.length
    historyConversations = activeRows.filter((row) => historyIds.has(String(row.id))).length
    allowedConversations = restrictWorkspaces ? cwds.filter(isAllowedWorkspacePath).length : cwds.length
    workspacePaths = [...new Set(cwds.map((value) => path.resolve(value)))]
    const rowsWithRollout = activeRows.filter((row) => stringValue(row.rollout_path))
    rolloutThreadIds = rowsWithRollout.map((row) => String(row.id))
    rolloutPaths = rowsWithRollout
      .flatMap((row) => {
        const value = stringValue(row.rollout_path)
        return value ? [path.resolve(codexHome, value)] : []
      })
  })

  const automations = (await readdir(path.join(codexHome, 'automations'), { withFileTypes: true }).catch(() => []))
    .filter((entry) => entry.isDirectory())
  const automationCount = await Promise.all(automations.map(async (entry) => (
    await fileExists(path.join(codexHome, 'automations', entry.name, 'automation.toml')) ? 1 : 0
  )))
  const skills = (await readdir(path.join(codexHome, 'skills'), { withFileTypes: true }).catch(() => []))
    .filter((entry) => entry.isDirectory())
  const skillCount = await Promise.all(skills.map(async (entry) => (
    await fileExists(path.join(codexHome, 'skills', entry.name, 'SKILL.md')) ? 1 : 0
  )))
  let memories = 0
  if (await fileExists(path.join(codexHome, 'memories_1.sqlite'))) {
    memories = await withCodexDatabase(path.join(codexHome, 'memories_1.sqlite'), (database) => (
      numberValue(database.prepare('select count(*) as count from stage1_outputs').get()?.count) || 0
    ))
  }
  let mcpServers = 0
  let plugins = 0
  const config = await readFile(path.join(codexHome, 'config.toml'), 'utf8').catch(() => '')
  if (config) {
    const parsed = TOML.parse(config) as Record<string, unknown>
    mcpServers = Object.keys(asRecord(parsed.mcp_servers) || {}).length
    plugins = Object.keys(asRecord(parsed.plugins) || {}).length
  }
  const availability = await Promise.all(workspacePaths.map(isDirectory))
  const rolloutAvailability = await Promise.all(rolloutPaths.map(fileExists))
  const fullRolloutCount = rolloutAvailability.filter(Boolean).length
  const overlap = rolloutThreadIds.filter((id, index) => rolloutAvailability[index] && historyIds.has(id)).length
  const fullConversations = Math.min(conversations, fullRolloutCount + historyConversations - overlap)
  return {
    available: true,
    conversations,
    allowedConversations,
    fullConversations,
    metadataOnlyConversations: Math.max(0, conversations - fullConversations),
    workspaces: workspacePaths.length,
    allowedWorkspaces: restrictWorkspaces ? workspacePaths.filter(isAllowedWorkspacePath).length : workspacePaths.length,
    automations: automationCount.reduce<number>((total, value) => total + value, 0),
    memories,
    skills: skillCount.reduce<number>((total, value) => total + value, 0),
    mcpServers,
    plugins,
    unavailableWorkspaces: workspacePaths.filter((workspacePath, index) => (!restrictWorkspaces || isAllowedWorkspacePath(workspacePath)) && !availability[index]).length,
    workspaceItems: workspacePaths.map((workspacePath, index) => ({
      path: workspacePath,
      name: workspaceName(workspacePath),
      conversations: workspaceConversationCounts.get(workspacePath) || 0,
      available: availability[index],
    })),
  }
}

export async function importCodexSnapshot(
  data: CodexImportData,
  save: () => Promise<void>,
  options: CodexImportOptions = {},
  onProgress: (progress: CodexImportProgress) => void = () => {},
): Promise<CodexImportResult> {
  const startedAt = new Date().toISOString()
  onProgress({ phase: 'preparing', current: 0, startedAt })
  const codexHome = path.resolve(process.env.CODEX_HOME || path.join(os.homedir(), '.codex'))
  const snapshotRoot = codexImportRoot()
  await mkdir(snapshotRoot, { recursive: true })
  const includeConversations = options.includeConversations !== false
  const includeWorkspaces = options.includeWorkspaces !== false
  if (includeConversations && !includeWorkspaces) throw new Error('导入 Codex 对话时需要同时导入对应工作区。')
  const selectedPaths = options.selectedWorkspaces ? new Set(options.selectedWorkspaces.map((workspacePath) => path.resolve(workspacePath))) : null
  const restrictWorkspaces = data.restrictWorkspaces === true
  const deletedIds = new Set(data.deletedConversationIds || [])
  const baseThreads = (await readCodexThreads(codexHome, options.includeArchived === true)).filter((thread) => (
    !deletedIds.has(`codex:${thread.id}`)
    && (!restrictWorkspaces || isAllowedWorkspacePath(thread.cwd))
  ))
  const candidateThreads = selectedPaths ? baseThreads.filter((thread) => selectedPaths.has(path.resolve(thread.cwd))) : baseThreads
  const threads = includeConversations ? candidateThreads : []
  const activeIds = new Set(baseThreads.map((thread) => thread.id))
  const manifest = await readManifest(snapshotRoot)
  const nextManifest: ImportManifest = {
    version: 1,
    importedAt: new Date().toISOString(),
    threads: selectedPaths || !includeConversations ? { ...manifest.threads } : {},
  }
  const importedWorkspaces = new Map<string, Awaited<ReturnType<typeof ensureCodexWorkspace>>>()
  let imported = 0
  let updated = 0
  let unchanged = 0
  let failed = 0
  let fullConversations = 0
  let metadataOnlyConversations = 0
  let skippedEmpty = 0
  const previousIndex = JSON.parse(await readFile(path.join(snapshotRoot, 'conversation-index.json'), 'utf8').catch(() => '[]')) as Array<{ id?: unknown; metadataOnly?: unknown }>
  const metadataOnlyIds = new Set<string>(previousIndex.filter((entry) => entry.metadataOnly === true && typeof entry.id === 'string').map((entry) => entry.id as string))
  const historyPath = path.join(codexHome, 'thread_history_1.sqlite')
  const history = await readCodexHistoryFingerprint(historyPath)
  const workspaceOnlyPaths = !includeConversations && includeWorkspaces
    ? [...new Set(candidateThreads.map((thread) => thread.cwd))]
    : []
  const totalSteps = threads.length + workspaceOnlyPaths.length + 2
  let completedSteps = 0
  const report = (phase: CodexImportProgressPhase, phaseCurrent?: number, phaseTotal?: number) => {
    onProgress({ phase, current: completedSteps, total: totalSteps, phaseCurrent, phaseTotal, startedAt })
  }
  const initialPhase = includeConversations ? 'conversations' : workspaceOnlyPaths.length > 0 ? 'workspaces' : 'resources'
  report(initialPhase, 0, initialPhase === 'conversations' ? threads.length : initialPhase === 'workspaces' ? workspaceOnlyPaths.length : 1)

  for (const thread of threads) {
    try {
      const sourceStat = thread.rolloutPath ? await stat(thread.rolloutPath).catch(() => null) : null
      const previous = manifest.threads[thread.id]
      const snapshotPath = path.join(snapshotRoot, 'conversations', `${safeId(thread.id)}.json`)
      const snapshotExists = await fileExists(snapshotPath)
      const historyFingerprint = history.get(thread.id) || ''
      const canReuse = snapshotExists && (
        sourceStat
          ? previous?.size === sourceStat.size && previous?.mtimeMs === sourceStat.mtimeMs
          : previous?.missing === true || Boolean(previous)
      ) && (previous?.historyFingerprint || '') === historyFingerprint
      let snapshot: ConversationSnapshot

      if (canReuse) {
        snapshot = JSON.parse(await readFile(snapshotPath, 'utf8')) as ConversationSnapshot
      } else {
        let parsed = sourceStat ? await parseCodexJournal(
          createInterface({ input: createReadStream(thread.rolloutPath, { encoding: 'utf8' }), crlfDelay: Infinity }),
          thread,
        ) : null
        const historyParsed = historyFingerprint ? await readCodexHistoryThread(historyPath, thread.id, thread) : null
        const rolloutHasMessages = Boolean(sourceStat && parsed && parsed.messages.length > 0)
        if (historyParsed) parsed = historyParsed
        if (!parsed || parsed.messages.length === 0) {
          const text = thread.firstUserMessage || thread.preview
          if (!text) {
            nextManifest.threads[thread.id] = {
              ...(sourceStat ? { size: sourceStat.size, mtimeMs: sourceStat.mtimeMs } : { size: 0, mtimeMs: 0, missing: true }),
              historyFingerprint,
            }
            skippedEmpty += 1
            continue
          }
          parsed = {
            title: thread.title || text.slice(0, 80) || 'Codex conversation',
            model: thread.model || 'unknown',
            createdAt: thread.createdAt,
            updatedAt: thread.updatedAt,
            messages: [{
              id: `${thread.id}-metadata-user`, role: 'user', text,
              createdAt: thread.createdAt, status: 'completed', tools: [],
            }],
          }
        }
        snapshot = {
          source: 'codex',
          sourceId: thread.id,
          workspacePath: thread.cwd,
          title: parsed.title || thread.title || 'Codex conversation',
          model: parsed.model || thread.model || 'unknown',
          createdAt: parsed.createdAt || thread.createdAt,
          updatedAt: parsed.updatedAt || thread.updatedAt,
          messages: parsed.messages,
          metadataOnly: !historyParsed && !rolloutHasMessages,
        }
        await writeJson(snapshotPath, snapshot)
      }

      nextManifest.threads[thread.id] = {
        ...(sourceStat ? { size: sourceStat.size, mtimeMs: sourceStat.mtimeMs } : { size: 0, mtimeMs: 0, missing: true }),
        historyFingerprint,
      }
      if (snapshot.messages.length === 0) {
        skippedEmpty += 1
        continue
      }
      const id = `codex:${thread.id}`
      const existing = data.conversations.find((conversation) => conversation.id === id || conversation.sourcePath === snapshotPath)
      const continued = Boolean(existing?.runtimeId || existing?.astraSnapshotPath)
      const previousPath = existing && data.workspaces.find((item) => item.id === existing.workspaceId)?.path
      const workspaceResult = importedWorkspaces.get(thread.cwd)
        ?? await ensureCodexWorkspace(data, thread.cwd, { importSkills: options.resources?.skills !== false })
      importedWorkspaces.set(thread.cwd, workspaceResult)
      const { workspace, available } = workspaceResult
      if (existing) {
        existing.workspaceId = workspace.id
        if (previousPath !== workspace.path) resetCodexRuntime(existing)
        existing.resumeUnavailable = !available
        if (!continued) {
          existing.title = existing.titleOverride || snapshot.title
          existing.model = snapshot.model
          existing.createdAt = snapshot.createdAt
          existing.updatedAt = snapshot.updatedAt
          existing.messages = snapshot.messages
        }
        existing.source = 'codex'
        existing.sourcePath = snapshotPath
        if (canReuse) unchanged += 1
        else updated += 1
      } else {
        data.conversations.unshift({
          id,
          workspaceId: workspace.id,
          title: snapshot.title,
          model: snapshot.model,
          messages: snapshot.messages,
          createdAt: snapshot.createdAt,
          updatedAt: snapshot.updatedAt,
          source: 'codex',
          sourcePath: snapshotPath,
          resumeUnavailable: !available,
        })
        imported += 1
      }
      if (snapshot.metadataOnly) {
        metadataOnlyConversations += 1
        metadataOnlyIds.add(id)
      } else {
        fullConversations += 1
        metadataOnlyIds.delete(id)
      }
    } catch (error) {
      console.warn('Codex conversation import failed:', thread.id, error instanceof Error ? error.message : String(error))
      failed += 1
    } finally {
      completedSteps += 1
      report('conversations', completedSteps, threads.length)
    }
  }

  for (const sourcePath of workspaceOnlyPaths) {
    try {
      const result = await ensureCodexWorkspace(data, sourcePath, { importSkills: options.resources?.skills !== false, retainEmpty: true })
      importedWorkspaces.set(sourcePath, result)
    } finally {
      completedSteps += 1
      report('workspaces', completedSteps - threads.length, workspaceOnlyPaths.length)
    }
  }

  const workspacePaths = new Map([...importedWorkspaces].filter(([, entry]) => entry.available).map(([sourcePath, entry]) => [path.resolve(sourcePath), entry.workspace.path]))
  report('resources', 0, 1)
  const resources = await importResources(codexHome, snapshotRoot, workspacePaths, options.resources)
  const resourceActivation = await activateImportedResources(snapshotRoot, codexHome, options.resources).catch(() => undefined)
  completedSteps += 1
  report('resources', 1, 1)
  report('saving', 0, 1)
  if (restrictWorkspaces) {
    const policy = applyWorkspacePolicy({
      workspaces: data.workspaces,
      conversations: data.conversations,
      settings: data.settings || { model: 'unknown', permissionMode: 'prompt', activeWorkspaceId: '', activeConversationId: null },
    })
    data.workspaces = policy.workspaces
    data.conversations = policy.conversations
    if (data.settings) data.settings = policy.settings
  }
  const summary: CodexImportSummary = {
    importedAt: nextManifest.importedAt,
    conversations: threads.length - failed - skippedEmpty,
    fullConversations,
    metadataOnlyConversations,
    workspaces: importedWorkspaces.size,
    automations: resources.automations,
    memories: resources.memories,
    skills: resources.skills,
    mcpServers: resources.mcpServers,
    plugins: resources.plugins,
    unavailableWorkspaces: [...importedWorkspaces.values()].filter((entry) => !entry.available).length,
    ...(resourceActivation ? { resources: resourceActivation } : {}),
  }
  data.codexImport = summary
  data.conversations.sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
  await writeJson(path.join(snapshotRoot, 'manifest.json'), nextManifest)
  await writeJson(path.join(snapshotRoot, 'active-threads.json'), [...activeIds].sort())
  await writeJson(path.join(snapshotRoot, 'summary.json'), summary)
  await writeJson(path.join(snapshotRoot, 'conversation-index.json'), data.conversations
    .filter((conversation) => conversation.source === 'codex' && conversation.sourcePath)
    .map((conversation) => {
      const workspace = data.workspaces.find((item) => item.id === conversation.workspaceId)
      return {
        id: conversation.id,
        workspacePath: workspace?.path || '',
        codexSourcePath: workspace?.codexSourcePath || workspace?.path,
        title: conversation.title,
        model: conversation.model,
        createdAt: conversation.createdAt,
        updatedAt: conversation.updatedAt,
        snapshotPath: conversation.sourcePath!,
        metadataOnly: metadataOnlyIds.has(conversation.id),
        continued: Boolean(conversation.runtimeId || conversation.astraSnapshotPath),
        astraSnapshotPath: conversation.astraSnapshotPath,
        runtimeId: conversation.runtimeId,
        contextSeeded: conversation.contextSeeded,
      }
    }))
  await save()
  completedSteps += 1
  report('saving', 1, 1)
  return { ...summary, imported, updated, unchanged, failed }
}

export async function recoverCodexImportMetadata(
  data: CodexImportData,
  options: { includeArchived?: boolean } = {},
): Promise<boolean> {
  const deletedIds = new Set(data.deletedConversationIds || [])
  const snapshotRoot = codexImportRoot()
  const conversationsRoot = path.join(snapshotRoot, 'conversations')
  let summary: CodexImportSummary | null = null
  try {
    summary = JSON.parse(await readFile(path.join(snapshotRoot, 'summary.json'), 'utf8')) as CodexImportSummary
  } catch {
    summary = null
  }
  let entries: SnapshotIndexEntry[] = []
  try {
    entries = JSON.parse(await readFile(path.join(snapshotRoot, 'conversation-index.json'), 'utf8')) as SnapshotIndexEntry[]
  } catch {
    entries = []
  }
  const entryById = new Map(entries.filter((entry) => entry && typeof entry.id === 'string').map((entry) => [entry.id, entry]))
  const snapshots = new Map<string, ConversationSnapshot>()
  let indexChanged = false
  for (const file of await readdir(conversationsRoot, { withFileTypes: true }).catch(() => [])) {
    if (!file.isFile() || !file.name.endsWith('.json')) continue
    const snapshotPath = path.join(conversationsRoot, file.name)
    let snapshot: ConversationSnapshot
    try {
      snapshot = JSON.parse(await readFile(snapshotPath, 'utf8')) as ConversationSnapshot
    } catch {
      continue
    }
    if (snapshot.source !== 'codex' || !snapshot.sourceId) continue
    snapshots.set(snapshot.sourceId, snapshot)
    const id = `codex:${snapshot.sourceId}`
    const existingEntry = entryById.get(id)
    if (existingEntry) {
      indexChanged ||= existingEntry.snapshotPath !== snapshotPath
        || existingEntry.title !== snapshot.title || existingEntry.model !== snapshot.model
        || existingEntry.createdAt !== snapshot.createdAt || existingEntry.updatedAt !== snapshot.updatedAt
        || existingEntry.metadataOnly !== Boolean(snapshot.metadataOnly)
      existingEntry.snapshotPath = snapshotPath
      existingEntry.title = snapshot.title
      existingEntry.model = snapshot.model
      existingEntry.createdAt = snapshot.createdAt
      existingEntry.updatedAt = snapshot.updatedAt
      existingEntry.metadataOnly = Boolean(snapshot.metadataOnly)
      continue
    }
    entryById.set(id, {
      id,
      workspacePath: snapshot.workspacePath,
      title: snapshot.title,
      model: snapshot.model,
      createdAt: snapshot.createdAt,
      updatedAt: snapshot.updatedAt,
      snapshotPath,
      metadataOnly: Boolean(snapshot.metadataOnly),
    })
  }
  entries = [...entryById.values()]
  const activeIds = options.includeArchived ? null : new Set((await readCodexThreads(
    path.resolve(process.env.CODEX_HOME || path.join(os.homedir(), '.codex')), false,
  ).catch(() => [])).map((thread) => thread.id))
  const allowedEntries = entries.filter((entry) => {
    const sourcePath = entry.codexSourcePath || entry.workspacePath
    return !deletedIds.has(entry.id)
      && (!activeIds || activeIds.has(entry.id.slice('codex:'.length)))
      && sourcePath
      && (data.restrictWorkspaces !== true || isAllowedWorkspacePath(sourcePath))
      && isCodexImportConversationPath(entry.snapshotPath)
      && Boolean(snapshots.get(entry.id.slice('codex:'.length))?.messages.length)
  })
  let changed = indexChanged || allowedEntries.length !== entries.length
  const recoveredWorkspaces = new Map<string, Awaited<ReturnType<typeof ensureCodexWorkspace>>>()
  for (const entry of allowedEntries) {
    const sourcePath = entry.codexSourcePath || entry.workspacePath
    if (!entry.id || !sourcePath || !entry.snapshotPath) continue
    let recovered = recoveredWorkspaces.get(sourcePath)
    if (!recovered) {
      recovered = await ensureCodexWorkspace(data, sourcePath, { allowCreate: false })
      recoveredWorkspaces.set(sourcePath, recovered)
      changed ||= recovered.changed
    }
    const { workspace, available } = recovered
    const existing = data.conversations.find((conversation) => conversation.id === entry.id)
    const snapshot = await readCodexConversationSnapshot(entry.snapshotPath)
    if (existing) {
      if (existing.workspaceId !== workspace.id) {
        existing.workspaceId = workspace.id
        resetCodexRuntime(existing)
        changed = true
      }
      if (Boolean(existing.resumeUnavailable) !== !available) {
        existing.resumeUnavailable = !available
        changed = true
      }
      if (!existing.runtimeId && !existing.astraSnapshotPath && snapshot && snapshot.messages.length > existing.messages.length) {
        existing.messages = snapshot.messages
        existing.title = existing.titleOverride || snapshot.title
        existing.model = snapshot.model
        existing.createdAt = snapshot.createdAt
        existing.updatedAt = snapshot.updatedAt
        changed = true
      }
    } else {
      data.conversations.unshift({
        id: entry.id,
        workspaceId: workspace.id,
        title: entry.title,
        model: entry.model,
        messages: snapshot?.messages || [],
        createdAt: entry.createdAt,
        updatedAt: entry.updatedAt,
        source: 'codex',
        sourcePath: entry.snapshotPath,
        astraSnapshotPath: entry.astraSnapshotPath,
        runtimeId: entry.workspacePath === workspace.path ? entry.runtimeId : undefined,
        contextSeeded: entry.workspacePath === workspace.path && entry.contextSeeded,
        resumeUnavailable: !available,
      })
      changed = true
    }
    const resolvedSource = workspace.codexSourcePath || workspace.path
    if (entry.workspacePath !== workspace.path || entry.codexSourcePath !== resolvedSource) {
      entry.workspacePath = workspace.path
      entry.codexSourcePath = resolvedSource
      changed = true
    }
  }
  if (allowedEntries.length === 0) return false
  if (changed) {
    data.codexImport = {
      ...(summary || {
        importedAt: new Date().toISOString(), workspaces: data.workspaces.length,
        automations: 0, memories: 0, skills: 0, mcpServers: 0, plugins: 0, unavailableWorkspaces: 0,
      }),
      conversations: allowedEntries.length,
      fullConversations: allowedEntries.filter((entry) => !entry.metadataOnly).length,
      metadataOnlyConversations: allowedEntries.filter((entry) => entry.metadataOnly).length,
    }
    await writeJson(path.join(snapshotRoot, 'conversation-index.json'), allowedEntries)
    await writeJson(path.join(snapshotRoot, 'summary.json'), data.codexImport)
  }
  return changed
}

export async function readCodexConversationSnapshot(sourcePath: string): Promise<ConversationSnapshot | null> {
  const root = codexImportRoot()
  const relative = path.relative(root, sourcePath)
  if (!relative || relative.startsWith('..') || path.isAbsolute(relative)) return null
  try {
    const snapshot = JSON.parse(await readFile(sourcePath, 'utf8')) as ConversationSnapshot
    return snapshot.source === 'codex' && Array.isArray(snapshot.messages) ? snapshot : null
  } catch {
    return null
  }
}

async function readCodexThreads(codexHome: string, includeArchived: boolean): Promise<CodexThread[]> {
  const databasePath = path.join(codexHome, 'state_5.sqlite')
  await access(databasePath)
  return withCodexDatabase(databasePath, (database) => {
    const rows = database.prepare(`
      select id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived
      from threads
      order by updated_at desc
    `).all() as unknown as Array<Record<string, unknown>>
    const threads: CodexThread[] = []
    for (const row of rows) {
      const id = stringValue(row.id)
      const cwd = stringValue(row.cwd)
      const rolloutPath = stringValue(row.rollout_path)
      if (!id || !cwd) continue
      const resolvedRollout = path.resolve(codexHome, rolloutPath || '')
      const archived = row.archived === 1 || row.archived === true || isArchivedCodexRollout(codexHome, resolvedRollout)
      if (!includeArchived && archived) continue
      if (rolloutPath && !isInside(codexHome, resolvedRollout)) continue
      threads.push({
        id,
        title: stringValue(row.title) || '',
        cwd: path.resolve(cwd),
        model: stringValue(row.model) || 'unknown',
        createdAt: toIso(row.created_at),
        updatedAt: toIso(row.updated_at),
        rolloutPath: rolloutPath ? resolvedRollout : '',
        archived,
        firstUserMessage: stringValue(row.first_user_message) || '',
        preview: stringValue(row.preview) || '',
      })
    }
    return threads
  })
}

async function importResources(codexHome: string, snapshotRoot: string, workspacePaths: Map<string, string>, selection: CodexImportOptions['resources'] = {}): Promise<ImportCounts> {
  const counts: ImportCounts = { automations: 0, memories: 0, skills: 0, mcpServers: 0, plugins: 0 }
  if (selection.automations !== false) {
    const automationsRoot = path.join(codexHome, 'automations')
    const automationTarget = path.join(snapshotRoot, 'automations')
    await rm(automationTarget, { recursive: true, force: true })
    await mkdir(automationTarget, { recursive: true })
    for (const entry of await readdir(automationsRoot, { withFileTypes: true }).catch(() => [])) {
      if (!entry.isDirectory()) continue
      const source = path.join(automationsRoot, entry.name, 'automation.toml')
      if (!await fileExists(source)) continue
      try {
        const parsed = TOML.parse(await readFile(source, 'utf8')) as Record<string, unknown>
        await writeJson(path.join(automationTarget, `${safeId(entry.name)}.json`), sanitizeValue(parsed))
        counts.automations += 1
      } catch {
        continue
      }
    }
  }

  if (selection.skills !== false) {
    const skillsSource = path.join(codexHome, 'skills')
    const skillsTarget = path.join(snapshotRoot, 'skills')
    await rm(skillsTarget, { recursive: true, force: true })
    await mkdir(skillsTarget, { recursive: true })
    await copyTextSnapshot(skillsSource, skillsTarget)
    counts.skills = await countTopLevelManifests(skillsSource, 'SKILL.md')
  }

  let cachedPluginCount = 0
  if (selection.plugins !== false) {
    const pluginsSource = path.join(codexHome, 'plugins')
    const pluginsTarget = path.join(snapshotRoot, 'plugins')
    await rm(pluginsTarget, { recursive: true, force: true })
    await mkdir(pluginsTarget, { recursive: true })
    cachedPluginCount = await copyTextSnapshot(pluginsSource, pluginsTarget)
    counts.plugins = cachedPluginCount
  }

  const configPath = path.join(codexHome, 'config.toml')
  const config = await readFile(configPath, 'utf8').catch(() => '')
  if (config) {
    const parsed = TOML.parse(config) as Record<string, unknown>
    const mcpServers = sanitizeValue(asRecord(parsed.mcp_servers) || {})
    const plugins = sanitizeValue(asRecord(parsed.plugins) || {})
    const projects = Object.keys(asRecord(parsed.projects) || {})
      .map((projectPath) => ({ path: workspacePaths.get(path.resolve(projectPath)) }))
      .filter((project): project is { path: string } => Boolean(project.path))
    await writeJson(path.join(snapshotRoot, 'projects.json'), { importedAt: new Date().toISOString(), projects })
    if (selection.mcpServers !== false) {
      await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), { importedAt: new Date().toISOString(), servers: mcpServers })
      counts.mcpServers = Object.keys(asRecord(mcpServers) || {}).length
    }
    if (selection.plugins !== false) {
      await writeJson(path.join(snapshotRoot, 'plugin-config.json'), { importedAt: new Date().toISOString(), plugins })
      counts.plugins = Object.keys(asRecord(plugins) || {}).length || cachedPluginCount
    }
  }

  const memoriesPath = path.join(codexHome, 'memories_1.sqlite')
  if (selection.memories !== false && await fileExists(memoriesPath)) {
    const memories = await withCodexDatabase(memoriesPath, (database) => {
      const rows = database.prepare(`
        select thread_id, raw_memory, rollout_summary, rollout_slug, generated_at, usage_count, last_usage
        from stage1_outputs
        order by generated_at desc
      `).all() as unknown as Array<Record<string, unknown>>
      return rows.map((row) => ({
        threadId: stringValue(row.thread_id),
        memory: sanitizeText(stringValue(row.raw_memory) || ''),
        summary: sanitizeText(stringValue(row.rollout_summary) || ''),
        slug: stringValue(row.rollout_slug),
        generatedAt: numberValue(row.generated_at),
        usageCount: numberValue(row.usage_count),
        lastUsage: numberValue(row.last_usage),
      }))
    })
    await writeJson(path.join(snapshotRoot, 'memories.json'), { importedAt: new Date().toISOString(), memories })
    counts.memories = memories.length
  }
  return counts
}

type WorkspaceImportOptions = {
  allowCreate?: boolean
  importSkills?: boolean
  retainEmpty?: boolean
}

function resetCodexRuntime(conversation: Conversation): void {
  conversation.runtimeId = undefined
  conversation.contextSeeded = false
}

async function ensureCodexWorkspace(data: CodexImportData, sourcePath: string, options: WorkspaceImportOptions = {}) {
  const prepared = await prepareCodexWorkspace(sourcePath, options.allowCreate)
  const { available, mode } = prepared
  if (options.importSkills && available && (mode === 'worktree' || mode === 'legacy')) {
    await importCodexWorkspaceSkills(prepared.sourcePath, prepared.path, codexImportRoot()).catch(() => undefined)
  }

  const imported = data.workspaces.find((workspace) => workspace.codexSourcePath === prepared.sourcePath
    || workspace.codexSourcePath === sourcePath)
  const native = data.workspaces.find((workspace) => !isCodexWorkspace(workspace)
    && (workspace.path === sourcePath || workspace.path === prepared.sourcePath))
  // Keep a pre-existing native workspace and its Astra conversations independent of Codex reset.
  if (!imported && native && (mode === 'local' || mode === 'history')) {
    const changed = Boolean(native.available !== false) !== available
    if (changed) native.available = available
    return { workspace: native, available, changed }
  }

  const reusable = native && data.conversations.some((item) => item.workspaceId === native.id && item.source === 'codex')
    && data.conversations.every((item) => item.workspaceId !== native.id || item.source === 'codex')
  const workspace = imported || (reusable ? native : undefined)
  if (workspace) {
    const moved = workspace.path !== prepared.path
    const changed = moved || workspace.available !== available || workspace.codexWorkspaceMode !== mode
      || workspace.codexSourcePath !== prepared.sourcePath || Boolean(options.retainEmpty && !workspace.retainEmpty)
    if (changed) {
      workspace.path = prepared.path
      workspace.codexSourcePath = prepared.sourcePath
      workspace.codexWorkspaceMode = mode
      workspace.managed = true
      workspace.available = available
      if (options.retainEmpty) workspace.retainEmpty = true
      for (const conversation of data.conversations) {
        if (conversation.workspaceId !== workspace.id || conversation.source !== 'codex') continue
        if (moved) resetCodexRuntime(conversation)
        conversation.resumeUnavailable = !available
      }
    }
    return { workspace, available, changed }
  }

  const created: Workspace = {
    id: crypto.randomUUID(),
    path: prepared.path,
    name: workspaceName(prepared.sourcePath),
    available,
    managed: true,
    codexSourcePath: prepared.sourcePath,
    codexWorkspaceMode: mode,
    retainEmpty: options.retainEmpty,
  }
  data.workspaces.push(created)
  return { workspace: created, available, changed: true }
}

export async function migrateCodexWorkspacePaths(data: CodexImportData): Promise<boolean> {
  let changed = false
  const codexWorkspaceIds = new Set(data.conversations.filter((item) => item.source === 'codex').map((item) => item.workspaceId))
  for (const workspace of [...data.workspaces]) {
    if (!workspace.codexSourcePath && !codexWorkspaceIds.has(workspace.id)) continue
    // History created before source paths were persisted can still use a surviving copy.
    if (!workspace.codexSourcePath && isCodexWorkspace(workspace)) continue
    const prepared = await ensureCodexWorkspace(data, workspace.codexSourcePath || workspace.path, { allowCreate: false })
    changed ||= prepared.changed
    for (const conversation of data.conversations) {
      if (conversation.source !== 'codex' || conversation.workspaceId !== workspace.id) continue
      if (workspace.id !== prepared.workspace.id) {
        conversation.workspaceId = prepared.workspace.id
        if (workspace.path !== prepared.workspace.path) resetCodexRuntime(conversation)
        changed = true
      }
      if (Boolean(conversation.resumeUnavailable) !== !prepared.available) {
        conversation.resumeUnavailable = !prepared.available
        changed = true
      }
    }
  }
  return changed
}

async function countTopLevelManifests(root: string, manifestName: string): Promise<number> {
  const entries = await readdir(root, { withFileTypes: true }).catch(() => [])
  let count = 0
  for (const entry of entries) {
    if (entry.isDirectory() && await fileExists(path.join(root, entry.name, manifestName))) count += 1
  }
  return count
}

async function copyTextSnapshot(sourceRoot: string, targetRoot: string): Promise<number> {
  let count = 0
  async function visit(source: string, target: string): Promise<void> {
    const entries = await readdir(source, { withFileTypes: true }).catch(() => [])
    for (const entry of entries) {
      if (entry.name === '.git' || entry.name === 'node_modules' || entry.name === '.env') continue
      const sourcePath = path.join(source, entry.name)
      const targetPath = path.join(target, entry.name)
      const info = await lstat(sourcePath).catch(() => null)
      if (!info || info.isSymbolicLink()) continue
      if (info.isDirectory()) {
        await mkdir(targetPath, { recursive: true })
        await visit(sourcePath, targetPath)
      } else if (info.isFile()) {
        await mkdir(path.dirname(targetPath), { recursive: true })
        if (isTextFile(entry.name)) {
          const text = sanitizeText(await readFile(sourcePath, 'utf8'))
          await writeFile(targetPath, text, 'utf8')
        } else {
          const { copyFile } = await import('node:fs/promises')
          await copyFile(sourcePath, targetPath)
        }
        if (entry.name === 'SKILL.md' || entry.name === '.codex-plugin') count += 1
      }
    }
  }
  await visit(sourceRoot, targetRoot)
  return count
}

function sanitizeValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sanitizeValue)
  const record = asRecord(value)
  if (!record) return typeof value === 'string' ? sanitizeText(value) : value
  const result: Record<string, unknown> = {}
  for (const [key, item] of Object.entries(record)) {
    const lower = key.toLowerCase()
    if (lower === 'env' || lower === 'env_vars' || lower.includes('header') || lower.includes('token') || lower.includes('secret') || lower.includes('password') || lower.includes('auth')) {
      result[key] = redactStructure(item)
    } else {
      result[key] = sanitizeValue(item)
    }
  }
  return result
}

function redactStructure(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(() => '<redacted>')
  const record = asRecord(value)
  if (record) return Object.fromEntries(Object.keys(record).map((key) => [key, '<redacted>']))
  return '<redacted>'
}

function sanitizeText(text: string): string {
  return text
    .replace(/-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?-----END [^-]*PRIVATE KEY-----/g, '<redacted private key>')
    .replace(/\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b/g, '<redacted token>')
    .replace(/\b(?:sk|ghp|gho|ghu|ghs|ghr)-[A-Za-z0-9_-]{16,}\b/g, '<redacted token>')
    .replace(/\b(password|passwd|token|secret|api[_-]?key)\b\s*[:=]\s*["']?[^\s"',}]+/gi, '$1=<redacted>')
}

async function readManifest(snapshotRoot: string): Promise<ImportManifest> {
  try {
    const manifest = JSON.parse(await readFile(path.join(snapshotRoot, 'manifest.json'), 'utf8')) as ImportManifest
    return manifest.version === 1 && manifest.threads ? manifest : { version: 1, importedAt: '', threads: {} }
  } catch {
    return { version: 1, importedAt: '', threads: {} }
  }
}

async function writeJson(filePath: string, value: unknown): Promise<void> {
  await mkdir(path.dirname(filePath), { recursive: true })
  const temporary = `${filePath}.tmp`
  await writeFile(temporary, `${JSON.stringify(value, null, 2)}\n`, 'utf8')
  await rename(temporary, filePath)
}

function isInside(root: string, target: string): boolean {
  const relative = path.relative(root, target)
  return Boolean(relative) && !relative.startsWith('..') && !path.isAbsolute(relative)
}

async function fileExists(filePath: string): Promise<boolean> {
  try {
    await access(filePath)
    return true
  } catch {
    return false
  }
}

async function isDirectory(directory: string): Promise<boolean> {
  try {
    return (await stat(directory)).isDirectory()
  } catch {
    return false
  }
}

function isTextFile(name: string): boolean {
  return /\.(md|txt|json|toml|yaml|yml|js|mjs|cjs|ts|tsx|py|sh|css|html)$/i.test(name) || name.startsWith('.') && !name.includes('.')
}

function safeId(value: string): string {
  return value.replace(/[^A-Za-z0-9_-]/g, '_')
}

function toIso(value: unknown): string {
  const numeric = numberValue(value)
  if (numeric === null) return new Date().toISOString()
  const milliseconds = numeric < 10_000_000_000 ? numeric * 1000 : numeric
  return new Date(milliseconds).toISOString()
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' && value ? value : null
}

function numberValue(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}
