import { app } from 'electron'
import { link, mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises'
import path from 'node:path'
import type { ChatMessage, Conversation } from '@shared/types'

interface AstraConversationSnapshot {
  version: 1
  source: 'astra'
  id: string
  title: string
  model: string
  createdAt: string
  updatedAt: string
  messages: ChatMessage[]
}

const pendingWrites = new Map<string, Promise<void>>()

type SnapshotWriteMode = 'replace' | 'if-missing' | { recoveryBase: AstraConversationSnapshot }
type SnapshotRead = { kind: 'found'; snapshot: AstraConversationSnapshot } | { kind: 'missing' | 'unreadable' }

export const conversationRecoveryHint = '此会话的本地记录无法读取，原文件已保留。请检查文件权限或从备份恢复，再重试读取。'

export function astraConversationRoot(): string {
  return path.join(app.getPath('userData'), 'conversations', 'astra')
}

export function astraConversationPath(id: string): string {
  const safeId = path.basename(id).replace(/[^A-Za-z0-9._-]/g, '_')
  return path.join(astraConversationRoot(), `${safeId}.json`)
}

export function isAstraConversationPath(filePath: string): boolean {
  const relative = path.relative(astraConversationRoot(), filePath)
  return Boolean(relative) && !relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative)
}

export async function saveAstraConversationSnapshot(conversation: Conversation, mode: SnapshotWriteMode = 'replace'): Promise<string> {
  const file = astraConversationPath(conversation.id)
  const snapshot: AstraConversationSnapshot = {
    version: 1,
    source: 'astra',
    id: conversation.id,
    title: conversation.title,
    model: conversation.model,
    createdAt: conversation.createdAt,
    updatedAt: conversation.updatedAt,
    messages: conversation.messages,
  }
  const serialized = `${JSON.stringify(snapshot, null, 2)}\n`
  const write = (pendingWrites.get(file) || Promise.resolve())
    .then(() => writeSnapshot(file, snapshot.id, serialized, mode))
  const tail = write.catch(() => undefined)
  pendingWrites.set(file, tail)
  try {
    await write
    return file
  } finally {
    if (pendingWrites.get(file) === tail) pendingWrites.delete(file)
  }
}

async function writeSnapshot(file: string, id: string, serialized: string, mode: SnapshotWriteMode): Promise<void> {
  const existing = await readAstraConversationSnapshot(file)
  if (existing.kind === 'unreadable' || (existing.kind === 'found' && existing.snapshot.id !== id)) {
    throw new Error(conversationRecoveryHint)
  }
  if (existing.kind === 'found' && mode === 'if-missing') return
  // Preserve any snapshot changed after the recovery read.
  if (typeof mode === 'object' && (existing.kind !== 'found'
    || JSON.stringify(existing.snapshot) !== JSON.stringify(mode.recoveryBase))) return
  await mkdir(path.dirname(file), { recursive: true })
  const temporary = `${file}.${crypto.randomUUID()}.tmp`
  try {
    await writeFile(temporary, serialized, 'utf8')
    if (existing.kind === 'missing') {
      await link(temporary, file).catch((error: NodeJS.ErrnoException) => {
        if (mode === 'replace' || error.code !== 'EEXIST') throw error
      })
    } else {
      await rename(temporary, file)
    }
  } finally {
    await unlink(temporary).catch(() => undefined)
  }
}

export async function readAstraConversationSnapshot(filePath: string): Promise<SnapshotRead> {
  if (!isAstraConversationPath(filePath)) return { kind: 'unreadable' }
  let text: string
  try {
    text = await readFile(filePath, 'utf8')
  } catch (error) {
    return { kind: (error as NodeJS.ErrnoException).code === 'ENOENT' ? 'missing' : 'unreadable' }
  }
  try {
    const snapshot = JSON.parse(text) as AstraConversationSnapshot | null
    if (snapshot?.version === 1 && snapshot.source === 'astra' && typeof snapshot.id === 'string'
      && typeof snapshot.title === 'string' && typeof snapshot.model === 'string'
      && typeof snapshot.createdAt === 'string' && typeof snapshot.updatedAt === 'string'
      && Array.isArray(snapshot.messages) && snapshot.messages.every((message) => (
        message && typeof message.id === 'string' && typeof message.text === 'string' && Array.isArray(message.tools)
      ))) return { kind: 'found', snapshot }
  } catch {
    return { kind: 'unreadable' }
  }
  return { kind: 'unreadable' }
}
