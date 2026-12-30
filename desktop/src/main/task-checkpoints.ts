import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { app } from 'electron'
import type { ChatMessage, Conversation, TaskCheckpoint } from '@shared/types'

export const MAX_TASK_CHECKPOINTS = 80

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

const missingCheckpointAnchor = '此检查点无法与恢复后的消息确认对应关系。请从备份恢复原会话，或在已恢复的消息上重新保存检查点。'

export async function restoreCheckpointMessageIds(conversation: Conversation, runtimeId: string): Promise<void> {
  const checkpoints = (conversation.checkpoints || []).filter((checkpoint) => checkpoint.conversationId === conversation.id)
  const existingIds = new Set(conversation.messages.map((message) => message.id))
  const anchors = new Set(checkpoints.map((checkpoint) => checkpoint.messageId))
  const candidates = new Map<string, Set<ChatMessage>>()
  for (const checkpoint of checkpoints) {
    if (existingIds.has(checkpoint.messageId)
      || (checkpoint.runtimeId && checkpoint.runtimeId !== runtimeId)) continue
    const frozen = await readTaskCheckpointMessage(checkpoint).catch(() => null)
    if (!frozen?.text || frozen.id !== checkpoint.messageId) continue
    const matches = conversation.messages.filter((message) => message.role === frozen.role && message.text === frozen.text)
    if (matches.length !== 1 || anchors.has(matches[0].id)) continue
    const choices = candidates.get(frozen.id) || new Set<ChatMessage>()
    choices.add(matches[0])
    candidates.set(frozen.id, choices)
  }
  // Keep the original ID only when the evidence identifies one recovered message for one original ID.
  const targetCounts = new Map<ChatMessage, number>()
  for (const choices of candidates.values()) {
    for (const choice of choices) targetCounts.set(choice, (targetCounts.get(choice) || 0) + 1)
  }
  for (const [originalId, choices] of candidates) {
    const target = [...choices][0]
    if (choices.size === 1 && targetCounts.get(target) === 1) target.id = originalId
  }
  for (const message of conversation.messages) {
    const ids = checkpoints.filter((checkpoint) => checkpoint.messageId === message.id).map((checkpoint) => checkpoint.id)
    if (ids.length) message.checkpointIds = ids
  }
}

export function markMissingCheckpointAnchors(conversation: Conversation): void {
  const ids = new Set(conversation.messages.map((message) => message.id))
  for (const checkpoint of conversation.checkpoints || []) {
    if (!ids.has(checkpoint.messageId)) checkpoint.unavailableReason ||= missingCheckpointAnchor
    else if (checkpoint.unavailableReason === missingCheckpointAnchor) delete checkpoint.unavailableReason
  }
}

export async function checkpointHistory(conversation: Conversation, checkpoint: TaskCheckpoint): Promise<ChatMessage[]> {
  if (conversation.snapshotReadError) throw new Error(conversation.snapshotReadError)
  const index = conversation.messages.findIndex((message) => message.id === checkpoint.messageId)
  if (index < 0) throw new Error(checkpoint.unavailableReason || missingCheckpointAnchor)
  const history = structuredClone(conversation.messages.slice(0, index + 1))
  const snapshot = await readTaskCheckpointMessage(checkpoint)
  if (snapshot?.id === checkpoint.messageId) history[index] = snapshot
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

export async function removeTaskCheckpointData(checkpoint: TaskCheckpoint): Promise<void> {
  if (!checkpoint.messageSnapshotPath) return
  if (!isCheckpointSnapshotPath(checkpoint.messageSnapshotPath)) throw new Error('检查点消息快照路径无效。')
  await unlink(checkpoint.messageSnapshotPath).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== 'ENOENT') throw error
  })
}
