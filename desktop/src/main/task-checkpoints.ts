import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rename, rm, unlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { app } from 'electron'
import type { ChatMessage, Conversation, TaskCheckpoint, TaskCheckpointWorkspaceTree } from '@shared/types'
import { captureWorkspaceTree, type WorkspaceTreeSnapshot } from './change-set'

const execute = promisify(execFile)
const MAX_RESTORE_PATCH_BYTES = 50 * 1024 * 1024

export const MAX_TASK_CHECKPOINTS = 80

async function git(cwd: string, args: string[], env?: NodeJS.ProcessEnv): Promise<{ stdout: string; stderr: string }> {
  return execute('git', ['-C', cwd, ...args], {
    timeout: 30_000,
    maxBuffer: 50 * 1024 * 1024,
    ...(env ? { env } : {}),
  })
}

export function appendConversationCheckpoint(conversation: Conversation, checkpoint: TaskCheckpoint, pinnedCheckpointId?: string): TaskCheckpoint[] {
  conversation.checkpoints ||= []
  const limit = pinnedCheckpointId ? MAX_TASK_CHECKPOINTS - 1 : MAX_TASK_CHECKPOINTS
  const next = [checkpoint, ...conversation.checkpoints.filter((item) => item.id !== checkpoint.id)]
  if (pinnedCheckpointId) {
    const pinnedIndex = next.findIndex((item) => item.id === pinnedCheckpointId)
    if (pinnedIndex >= 0) {
      const [pinned] = next.splice(pinnedIndex, 1)
      next.splice(Math.min(1, next.length), 0, pinned)
    }
  }
  const evicted = next.slice(limit)
  conversation.checkpoints = next.slice(0, limit)
  const message = conversation.messages.find((item) => item.id === checkpoint.messageId)
  if (message) {
    message.checkpointIds ||= []
    const retainedIds = new Set(conversation.checkpoints.map((item) => item.id))
    message.checkpointIds = [checkpoint.id, ...message.checkpointIds.filter((id) => id !== checkpoint.id && retainedIds.has(id))].slice(0, MAX_TASK_CHECKPOINTS)
  }
  return evicted
}

function checkpointSnapshotRoot(): string {
  return path.join(app.getPath('userData'), 'checkpoints')
}

function checkpointSnapshotPath(checkpointId: string): string {
  const safeId = path.basename(checkpointId).replace(/[^A-Za-z0-9._-]/g, '_')
  return path.join(checkpointSnapshotRoot(), `${safeId}.json`)
}

function isCheckpointSnapshotPath(filePath: string): boolean {
  const relative = path.relative(checkpointSnapshotRoot(), filePath)
  return Boolean(relative) && !relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative)
}

export async function saveTaskCheckpointMessage(checkpointId: string, message: ChatMessage): Promise<string> {
  const file = checkpointSnapshotPath(checkpointId)
  await mkdir(path.dirname(file), { recursive: true, mode: 0o700 })
  const temporary = `${file}.${crypto.randomUUID()}.tmp`
  await writeFile(temporary, `${JSON.stringify(message, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 })
  await rename(temporary, file)
  return file
}

export async function readTaskCheckpointMessage(checkpoint: TaskCheckpoint): Promise<ChatMessage | null> {
  if (checkpoint.messageSnapshot) return structuredClone(checkpoint.messageSnapshot)
  if (!checkpoint.messageSnapshotPath) return null
  const file = checkpoint.messageSnapshotPath
  if (!isCheckpointSnapshotPath(file)) {
    throw new Error('检查点消息快照路径无效。')
  }
  try {
    return JSON.parse(await readFile(file, 'utf8')) as ChatMessage
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') throw new Error('检查点的消息快照已丢失。')
    throw error
  }
}

export async function checkpointHistory(conversation: Conversation, checkpoint: TaskCheckpoint): Promise<ChatMessage[]> {
  const index = conversation.messages.findIndex((message) => message.id === checkpoint.messageId)
  if (index < 0) throw new Error('检查点对应的消息已不存在。')
  const history = structuredClone(conversation.messages.slice(0, index + 1))
  const snapshot = await readTaskCheckpointMessage(checkpoint)
  if (snapshot) history[index] = snapshot
  return history
}

export function checkpointContinuationPrompt(checkpoint: TaskCheckpoint): string {
  return [
    `请从任务检查点继续：${checkpoint.label}。`,
    '先核对当前文件和已有结果，只继续未完成的部分；不要重复执行已经完成的工具或覆盖后续改动。',
    '如果检查点之后已有用户修改，请保留这些修改并说明冲突。',
  ].join('\n')
}

export function isLatestConversationCheckpoint(conversation: Conversation, checkpointId: string): boolean {
  return conversation.checkpoints?.[0]?.id === checkpointId
}

function checkpointRef(checkpoint: TaskCheckpoint, kind: 'worktree' | 'index'): string {
  const conversationId = path.basename(checkpoint.conversationId).replace(/[^A-Za-z0-9._-]/g, '_')
  const checkpointId = path.basename(checkpoint.id).replace(/[^A-Za-z0-9._-]/g, '_')
  return `refs/astra-desktop/checkpoints/${conversationId}/${checkpointId}/${kind}`
}

export async function retainTaskCheckpointTrees(checkpoint: TaskCheckpoint): Promise<void> {
  const target = checkpoint.workspaceTree
  if (!target) return
  await git(target.repoRoot, ['update-ref', checkpointRef(checkpoint, 'worktree'), target.worktreeTree])
  if (target.indexTree && target.indexTree !== target.worktreeTree) {
    await git(target.repoRoot, ['update-ref', checkpointRef(checkpoint, 'index'), target.indexTree])
  }
}

async function releaseTaskCheckpointTrees(checkpoint: TaskCheckpoint): Promise<void> {
  const target = checkpoint.workspaceTree
  if (!target) return
  await git(target.repoRoot, ['update-ref', '-d', checkpointRef(checkpoint, 'worktree')]).catch(() => undefined)
  await git(target.repoRoot, ['update-ref', '-d', checkpointRef(checkpoint, 'index')]).catch(() => undefined)
}

export async function removeTaskCheckpointData(checkpoint: TaskCheckpoint): Promise<void> {
  await releaseTaskCheckpointTrees(checkpoint)
  if (!checkpoint.messageSnapshotPath) return
  if (!isCheckpointSnapshotPath(checkpoint.messageSnapshotPath)) throw new Error('检查点消息快照路径无效。')
  await unlink(checkpoint.messageSnapshotPath).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== 'ENOENT') throw error
  })
}

async function restoreWorkspaceIndex(current: WorkspaceTreeSnapshot, target: TaskCheckpointWorkspaceTree): Promise<string> {
  if (!current.indexTree || !target.indexTree) throw new Error('检查点没有可恢复的 Git 索引快照。')
  const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-checkpoint-index-'))
  const env = { ...process.env, GIT_INDEX_FILE: path.join(temporary, 'index') }
  try {
    await git(current.repoRoot, ['read-tree', current.indexTree], env)
    await git(current.repoRoot, ['rm', '-r', '-f', '--cached', '--ignore-unmatch', '--', current.workspaceRelative], env)
    if (current.workspaceRelative === '.') {
      await git(current.repoRoot, ['read-tree', target.indexTree], env)
    } else if (target.workspaceIndexTree) {
      await git(current.repoRoot, ['read-tree', `--prefix=${current.workspaceRelative}/`, target.workspaceIndexTree], env)
    }
    const restored = (await git(current.repoRoot, ['write-tree'], env)).stdout.trim()
    await git(current.repoRoot, ['read-tree', restored])
    return restored
  } finally {
    await rm(temporary, { recursive: true, force: true })
  }
}

export async function restoreWorkspaceCheckpoint(
  workspacePath: string,
  checkpoint: TaskCheckpoint,
  confirmRestore = false,
): Promise<{ restored: boolean; worktreeTree: string }> {
  const target = checkpoint.workspaceTree
  if (!target) throw new Error(checkpoint.unavailableReason || '这个检查点没有可恢复的文件快照。')
  const current = await captureWorkspaceTree(workspacePath)
  if (!current) throw new Error('当前目录不是可用 Git 工作区。')
  if (current.repoRoot !== target.repoRoot || current.workspaceRelative !== target.workspaceRelative) {
    throw new Error('检查点与当前工作区不属于同一个 Git 仓库。')
  }
  if (current.worktreeTree === target.worktreeTree && current.indexTree === target.indexTree && current.workspaceIndexTree === target.workspaceIndexTree) {
    return { restored: false, worktreeTree: current.worktreeTree }
  }
  if (!confirmRestore) throw new Error('当前文件已发生变化，恢复检查点会覆盖后续改动。')

  const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-checkpoint-restore-'))
  const patchPath = path.join(temporary, 'restore.patch')
  try {
    const patch = (await git(current.repoRoot, [
      'diff',
      '--binary',
      '--full-index',
      '--no-ext-diff',
      '--unified=3',
      current.worktreeTree,
      target.worktreeTree,
      '--',
      target.workspaceRelative,
    ])).stdout
    if (Buffer.byteLength(patch, 'utf8') > MAX_RESTORE_PATCH_BYTES) throw new Error('检查点差异超过 50 MB，无法安全恢复。')
    if (patch.trim()) {
      await writeFile(patchPath, patch, { encoding: 'utf8', mode: 0o600 })
      await git(current.repoRoot, ['apply', '--check', '--whitespace=nowarn', patchPath])
    }
    const previousIndexTree = current.indexTree
    try {
      if (patch.trim()) await git(current.repoRoot, ['apply', '--whitespace=nowarn', patchPath])
      const restoredIndexTree = await restoreWorkspaceIndex(current, target)
      const restored = await captureWorkspaceTree(workspacePath)
      if (!restored || restored.worktreeTree !== target.worktreeTree || restored.indexTree !== restoredIndexTree || restored.workspaceIndexTree !== target.workspaceIndexTree) {
        throw new Error('恢复后的工作区校验失败。')
      }
      return { restored: true, worktreeTree: restored.worktreeTree }
    } catch (error) {
      if (patch.trim()) await git(current.repoRoot, ['apply', '--reverse', '--whitespace=nowarn', patchPath]).catch(() => undefined)
      if (previousIndexTree) await git(current.repoRoot, ['read-tree', previousIndexTree]).catch(() => undefined)
      throw error
    }
  } finally {
    await rm(temporary, { recursive: true, force: true })
  }
}
