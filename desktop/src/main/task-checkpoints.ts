import { execFile } from 'node:child_process'
import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { promisify } from 'node:util'
import { app } from 'electron'
import type { ChatMessage, Conversation, TaskCheckpoint } from '@shared/types'

const execute = promisify(execFile)

export const MAX_TASK_CHECKPOINTS = 80

async function git(cwd: string, args: string[], env?: NodeJS.ProcessEnv): Promise<{ stdout: string; stderr: string }> {
  return execute('git', ['-C', cwd, ...args], {
    timeout: 30_000,
    maxBuffer: 50 * 1024 * 1024,
    ...(env ? { env } : {}),
  })
}

export function appendConversationCheckpoint(conversation: Conversation, checkpoint: TaskCheckpoint): TaskCheckpoint[] {
  const next = [checkpoint, ...(conversation.checkpoints || []).filter((item) => item.id !== checkpoint.id)]
  const evicted = next.slice(MAX_TASK_CHECKPOINTS)
  conversation.checkpoints = next.slice(0, MAX_TASK_CHECKPOINTS)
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
