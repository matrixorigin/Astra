import { app } from 'electron'
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises'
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

export async function saveAstraConversationSnapshot(conversation: Conversation): Promise<string> {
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
  await mkdir(path.dirname(file), { recursive: true })
  const temporary = `${file}.${crypto.randomUUID()}.tmp`
  await writeFile(temporary, `${JSON.stringify(snapshot, null, 2)}\n`, 'utf8')
  await rename(temporary, file)
  return file
}

export async function readAstraConversationSnapshot(filePath: string): Promise<AstraConversationSnapshot | null> {
  if (!isAstraConversationPath(filePath)) return null
  try {
    const snapshot = JSON.parse(await readFile(filePath, 'utf8')) as AstraConversationSnapshot
    return snapshot.version === 1 && snapshot.source === 'astra' && Array.isArray(snapshot.messages) ? snapshot : null
  } catch {
    return null
  }
}
