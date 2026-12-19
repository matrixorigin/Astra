import { createHash } from 'node:crypto'
import { mkdirSync } from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type {
  ChatMessage,
  Conversation,
  ConversationSearchResult,
  Workspace,
  WorkspaceMemory,
  WorkspaceMemoryKind,
  WorkspaceMemoryPatch,
} from '@shared/types'
import { WORKSPACE_MEMORY_KINDS } from '@shared/types'

const CHUNK_SIZE = 1_200
const CHUNK_OVERLAP = 120
const MAX_SEARCH_RESULTS = 40
const cjkPattern = /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Hangul}]/u
const wordPattern = /[\p{L}\p{N}_]/u

interface MemoryRow {
  id: string
  workspace_id: string
  kind: string
  content: string
  status: string
  enabled: number
  source_conversation_id: string | null
  source_message_id: string | null
  created_at: string
  updated_at: string
}

interface ConversationRow {
  conversation_id: string
  workspace_id: string
  workspace_name: string
  title: string
  updated_at: string
  archived: number
  content_hash: string
}

function text(value: unknown): string {
  return typeof value === 'string' ? value : ''
}

function memoryFromRow(row: MemoryRow): WorkspaceMemory {
  return {
    id: row.id,
    workspaceId: row.workspace_id,
    kind: row.kind as WorkspaceMemoryKind,
    content: row.content,
    status: row.status === 'candidate' ? 'candidate' : 'confirmed',
    enabled: row.enabled === 1,
    ...(row.source_conversation_id ? { sourceConversationId: row.source_conversation_id } : {}),
    ...(row.source_message_id ? { sourceMessageId: row.source_message_id } : {}),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

function normalizeMemoryContent(content: string): string {
  const normalized = content.trim().replace(/\r\n/g, '\n')
  if (!normalized) throw new Error('记忆内容不能为空。')
  if (normalized.length > 2_000) throw new Error('单条记忆不能超过 2000 个字符。')
  return normalized
}

function normalizeKind(kind: WorkspaceMemoryKind): WorkspaceMemoryKind {
  if (!(WORKSPACE_MEMORY_KINDS as readonly string[]).includes(kind)) throw new Error('记忆类型无效。')
  return kind
}

function pushCjkTokens(tokens: string[], value: string): void {
  const characters = Array.from(value)
  if (characters.length === 1) {
    tokens.push(characters[0])
    return
  }
  for (const character of characters) tokens.push(character)
  for (let index = 0; index < characters.length - 1; index += 1) {
    tokens.push(`${characters[index]}${characters[index + 1]}`)
  }
}

/** Adds CJK unigrams/bigrams so the built-in FTS tokenizer can search Chinese phrases. */
export function searchTokens(value: string): string[] {
  const tokens: string[] = []
  let word = ''
  let cjk = ''
  const flushWord = () => {
    if (word) tokens.push(word)
    word = ''
  }
  const flushCjk = () => {
    if (cjk) pushCjkTokens(tokens, cjk)
    cjk = ''
  }
  for (const character of Array.from(value.normalize('NFKC').toLocaleLowerCase())) {
    if (cjkPattern.test(character)) {
      flushWord()
      cjk += character
    } else if (wordPattern.test(character)) {
      flushCjk()
      word += character
    } else {
      flushWord()
      flushCjk()
    }
  }
  flushWord()
  flushCjk()
  return [...new Set(tokens)]
}

function ftsQuery(query: string): string {
  return searchTokens(query).map((token) => {
    const quoted = `"${token.replace(/"/g, '""')}"`
    return /^[a-z0-9_]{2,}$/.test(token) ? `${quoted}*` : quoted
  }).join(' AND ')
}

export function chunkMessageText(value: string): string[] {
  const content = value.trim()
  if (!content) return []
  const chunks: string[] = []
  for (let start = 0; start < content.length; start += CHUNK_SIZE - CHUNK_OVERLAP) {
    chunks.push(content.slice(start, start + CHUNK_SIZE))
    if (start + CHUNK_SIZE >= content.length) break
  }
  return chunks
}

function messageIndexText(message: ChatMessage): string {
  const role = message.role === 'user' ? '用户' : message.role === 'assistant' ? '助手' : '系统'
  return `${role}\n${message.text}`.trim()
}

function conversationHash(conversation: Conversation): string {
  return createHash('sha256').update(JSON.stringify({
    title: conversation.title,
    updatedAt: conversation.updatedAt,
    archivedAt: conversation.archivedAt,
    messages: conversation.messages.map((message) => [message.id, message.role, message.text, message.status]),
  })).digest('hex')
}

function searchSnippet(content: string, query: string): string {
  const normalized = content.replace(/\s+/g, ' ').trim()
  const directQuery = query.trim().replace(/\s+/g, ' ')
  let matchIndex = directQuery ? normalized.toLocaleLowerCase().indexOf(directQuery.toLocaleLowerCase()) : -1
  if (matchIndex < 0 && query.trim()) {
    const tokens = searchTokens(query).filter((token) => token.length > 1).sort((a, b) => b.length - a.length)
    for (const token of tokens) {
      matchIndex = normalized.toLocaleLowerCase().indexOf(token)
      if (matchIndex >= 0) break
    }
  }
  const start = matchIndex > 120 ? matchIndex - 120 : 0
  const end = Math.min(normalized.length, start + 356)
  return `${start > 0 ? '…' : ''}${normalized.slice(start, end)}${end < normalized.length ? '…' : ''}`.slice(0, 360)
}

export function extractMemoryCandidates(message: ChatMessage): Array<{ kind: WorkspaceMemoryKind; content: string }> {
  if (message.role !== 'user' || message.status === 'queued') return []
  const candidates: Array<{ kind: WorkspaceMemoryKind; content: string }> = []
  for (const rawLine of message.text.split(/\r?\n/)) {
    const content = rawLine.trim().replace(/^[-*\d.)\s]+/, '').trim()
    if (content.length < 8 || content.length > 500) continue
    const explicit = /请记住|长期记忆|技术约定|验证方式|我们决定|已决定|remember that|from now on|we decided/i.test(content)
    const durablePreference = /以后|之后默认|默认(?:使用|采用|运行|验证)|优先沿用|prefer /i.test(content)
    const projectRule = /(?:必须|不要|不得|始终)/.test(content)
      && /(?:项目|工作区|仓库|代码|测试|验证|提交|分支|模型|供应商|默认|worktree|api|react|go)/i.test(content)
    if (!explicit && !durablePreference && !projectRule) continue
    const kind: WorkspaceMemoryKind = /验证|测试|test/i.test(content)
      ? 'verification'
      : /决定|已决定|we decided/i.test(content)
        ? 'decision'
        : /约定|必须|不要|不得|始终|worktree/i.test(content)
          ? 'convention'
          : 'preference'
    candidates.push({ kind, content })
  }
  return candidates
}

export class WorkspaceMemoryStore {
  private readonly database: DatabaseSync

  constructor(databasePath: string) {
    mkdirSync(path.dirname(databasePath), { recursive: true })
    this.database = new DatabaseSync(databasePath)
    this.database.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 3000;')
    this.database.exec(`
      CREATE TABLE IF NOT EXISTS workspace_memories (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        content TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('candidate', 'confirmed')),
        enabled INTEGER NOT NULL DEFAULT 0,
        source_conversation_id TEXT,
        source_message_id TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS workspace_memories_workspace
        ON workspace_memories(workspace_id, status, enabled, updated_at DESC);
      CREATE TABLE IF NOT EXISTS conversation_index (
        conversation_id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        workspace_name TEXT NOT NULL,
        title TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        archived INTEGER NOT NULL DEFAULT 0,
        content_hash TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS conversation_index_workspace
        ON conversation_index(workspace_id, updated_at DESC);
      CREATE TABLE IF NOT EXISTS conversation_chunks (
        conversation_id TEXT NOT NULL,
        message_id TEXT NOT NULL,
        chunk_index INTEGER NOT NULL,
        role TEXT NOT NULL,
        content TEXT NOT NULL,
        search_text TEXT NOT NULL,
        PRIMARY KEY(conversation_id, message_id, chunk_index),
        FOREIGN KEY(conversation_id) REFERENCES conversation_index(conversation_id) ON DELETE CASCADE
      );
      CREATE VIRTUAL TABLE IF NOT EXISTS conversation_fts USING fts5(
        search_text,
        content='conversation_chunks',
        content_rowid='rowid',
        tokenize='unicode61 remove_diacritics 2'
      );
    `)
  }

  close(): void {
    this.database.close()
  }

  listMemories(workspaceId: string, confirmedEnabledOnly = false): WorkspaceMemory[] {
    const condition = confirmedEnabledOnly ? "AND status = 'confirmed' AND enabled = 1" : ''
    const rows = this.database.prepare(`
      SELECT * FROM workspace_memories
      WHERE workspace_id = ? ${condition}
      ORDER BY CASE status WHEN 'candidate' THEN 0 ELSE 1 END, updated_at DESC
    `).all(workspaceId) as unknown as MemoryRow[]
    return rows.map(memoryFromRow)
  }

  createMemory(
    workspaceId: string,
    kind: WorkspaceMemoryKind,
    content: string,
    source?: { conversationId?: string; messageId?: string; candidate?: boolean },
  ): WorkspaceMemory {
    const now = new Date().toISOString()
    const id = crypto.randomUUID()
    const status = source?.candidate ? 'candidate' : 'confirmed'
    this.database.prepare(`
      INSERT INTO workspace_memories (
        id, workspace_id, kind, content, status, enabled,
        source_conversation_id, source_message_id, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      id,
      workspaceId,
      normalizeKind(kind),
      normalizeMemoryContent(content),
      status,
      status === 'confirmed' ? 1 : 0,
      source?.conversationId || null,
      source?.messageId || null,
      now,
      now,
    )
    return this.getMemory(id)
  }

  offerCandidates(conversation: Conversation): number {
    const existing = new Set(this.listMemories(conversation.workspaceId).map((memory) => memory.content.trim()))
    let created = 0
    const latestUser = [...conversation.messages].reverse().find((message) => message.role === 'user' && message.status !== 'queued')
    if (!latestUser) return 0
    for (const candidate of extractMemoryCandidates(latestUser)) {
      if (existing.has(candidate.content)) continue
      this.createMemory(conversation.workspaceId, candidate.kind, candidate.content, {
        conversationId: conversation.id,
        messageId: latestUser.id,
        candidate: true,
      })
      existing.add(candidate.content)
      created += 1
    }
    return created
  }

  getMemory(id: string): WorkspaceMemory {
    const row = this.database.prepare('SELECT * FROM workspace_memories WHERE id = ?').get(id) as unknown as MemoryRow | undefined
    if (!row) throw new Error('记忆不存在或已删除。')
    return memoryFromRow(row)
  }

  updateMemory(id: string, patch: WorkspaceMemoryPatch): WorkspaceMemory {
    const current = this.getMemory(id)
    const content = patch.content === undefined ? current.content : normalizeMemoryContent(patch.content)
    const kind = patch.kind === undefined ? current.kind : normalizeKind(patch.kind)
    if (patch.enabled === true && current.status !== 'confirmed') throw new Error('候选记忆需要先确认，才能启用。')
    const enabled = patch.enabled === undefined ? current.enabled : patch.enabled
    this.database.prepare(`
      UPDATE workspace_memories SET kind = ?, content = ?, enabled = ?, updated_at = ? WHERE id = ?
    `).run(kind, content, enabled ? 1 : 0, new Date().toISOString(), id)
    return this.getMemory(id)
  }

  confirmMemory(id: string): WorkspaceMemory {
    const current = this.getMemory(id)
    if (current.status !== 'candidate') return current
    this.database.prepare(`
      UPDATE workspace_memories SET status = 'confirmed', enabled = 1, updated_at = ? WHERE id = ?
    `).run(new Date().toISOString(), id)
    return this.getMemory(id)
  }

  deleteMemory(id: string): void {
    this.database.prepare('DELETE FROM workspace_memories WHERE id = ?').run(id)
  }

  clearMemories(workspaceId: string): number {
    return Number(this.database.prepare('DELETE FROM workspace_memories WHERE workspace_id = ?').run(workspaceId).changes)
  }

  syncConversations(conversations: Conversation[], workspaces: Workspace[]): void {
    const workspaceById = new Map(workspaces.map((workspace) => [workspace.id, workspace]))
    const searchable = conversations.filter((conversation) => (
      conversation.messages.length > 0 && !conversation.snapshotReadError && workspaceById.has(conversation.workspaceId)
    ))
    const activeIds = new Set(searchable.map((conversation) => conversation.id))
    const indexedIds = this.database.prepare('SELECT conversation_id FROM conversation_index').all() as unknown as Array<{ conversation_id: string }>
    for (const row of indexedIds) {
      if (!activeIds.has(row.conversation_id)) this.deleteConversation(row.conversation_id)
    }
    for (const conversation of searchable) this.indexConversation(conversation, workspaceById.get(conversation.workspaceId)!)
  }

  indexConversation(conversation: Conversation, workspace: Workspace): void {
    if (conversation.messages.length === 0 || conversation.snapshotReadError) {
      this.deleteConversation(conversation.id)
      return
    }
    const hash = conversationHash(conversation)
    const previous = this.database.prepare(`
      SELECT content_hash, workspace_id, workspace_name FROM conversation_index WHERE conversation_id = ?
    `).get(conversation.id) as unknown as Pick<ConversationRow, 'content_hash' | 'workspace_id' | 'workspace_name'> | undefined
    const archived = conversation.archivedAt ? 1 : 0
    if (previous?.content_hash === hash && previous.workspace_id === workspace.id && previous.workspace_name === workspace.name) return
    this.transaction(() => {
      this.database.prepare(`
        INSERT INTO conversation_index (
          conversation_id, workspace_id, workspace_name, title, updated_at, archived, content_hash
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(conversation_id) DO UPDATE SET
          workspace_id = excluded.workspace_id,
          workspace_name = excluded.workspace_name,
          title = excluded.title,
          updated_at = excluded.updated_at,
          archived = excluded.archived,
          content_hash = excluded.content_hash
      `).run(conversation.id, workspace.id, workspace.name, conversation.title, conversation.updatedAt, archived, hash)
      if (previous?.content_hash === hash) return
      this.deleteChunks(conversation.id)
      const insertChunk = this.database.prepare(`
        INSERT INTO conversation_chunks (conversation_id, message_id, chunk_index, role, content, search_text)
        VALUES (?, ?, ?, ?, ?, ?)
      `)
      const entries = [
        { id: 'title', role: '标题', text: conversation.title },
        ...conversation.messages.map((message) => ({ id: message.id, role: message.role, text: messageIndexText(message) })),
      ]
      for (const entry of entries) {
        const chunks = chunkMessageText(entry.text)
        chunks.forEach((chunk, index) => {
          insertChunk.run(conversation.id, entry.id, index, entry.role, chunk, searchTokens(chunk).join(' '))
        })
      }
      this.database.prepare(`
        INSERT INTO conversation_fts(rowid, search_text)
        SELECT rowid, search_text FROM conversation_chunks WHERE conversation_id = ?
      `).run(conversation.id)
    })
  }

  renameWorkspace(workspaceId: string, name: string): void {
    this.database.prepare('UPDATE conversation_index SET workspace_name = ? WHERE workspace_id = ?').run(name, workspaceId)
  }

  searchConversations(query: string, workspaceId: string | null): ConversationSearchResult[] {
    const match = ftsQuery(query)
    const scope = workspaceId ? 'AND conversation_index.workspace_id = ?' : ''
    const parameters = workspaceId ? [workspaceId] : []
    let rows: Array<ConversationRow & { content: string; rank?: number }>
    if (match) {
      rows = this.database.prepare(`
        SELECT conversation_index.*, conversation_chunks.content, bm25(conversation_fts) AS rank
        FROM conversation_fts
        JOIN conversation_chunks ON conversation_chunks.rowid = conversation_fts.rowid
        JOIN conversation_index ON conversation_index.conversation_id = conversation_chunks.conversation_id
        WHERE conversation_fts MATCH ? ${scope}
        ORDER BY CASE WHEN conversation_chunks.message_id = 'title' THEN 1 ELSE 0 END,
          rank, conversation_index.updated_at DESC
        LIMIT 120
      `).all(match, ...parameters) as unknown as Array<ConversationRow & { content: string; rank?: number }>
    } else {
      rows = this.database.prepare(`
        SELECT conversation_index.*, (
          SELECT content FROM conversation_chunks
          WHERE conversation_id = conversation_index.conversation_id AND message_id != 'title'
          ORDER BY rowid DESC LIMIT 1
        ) AS content
        FROM conversation_index
        WHERE 1 = 1 ${scope}
        ORDER BY conversation_index.updated_at DESC
        LIMIT ?
      `).all(...parameters, MAX_SEARCH_RESULTS) as unknown as Array<ConversationRow & { content: string }>
    }
    const results = new Map<string, ConversationSearchResult>()
    for (const row of rows) {
      if (results.has(row.conversation_id)) continue
      results.set(row.conversation_id, {
        conversationId: row.conversation_id,
        workspaceId: row.workspace_id,
        workspaceName: row.workspace_name,
        title: row.title,
        updatedAt: row.updated_at,
        snippet: searchSnippet(text(row.content), query),
        archived: row.archived === 1,
      })
      if (results.size >= MAX_SEARCH_RESULTS) break
    }
    return [...results.values()]
  }

  deleteConversation(id: string): void {
    this.transaction(() => {
      this.deleteChunks(id)
      this.database.prepare('DELETE FROM conversation_index WHERE conversation_id = ?').run(id)
    })
  }

  deleteCodexImportData(workspaceIds: ReadonlySet<string>): void {
    const ids = [...workspaceIds]
    const workspaceCondition = ids.length > 0 ? ` OR workspace_id IN (${ids.map(() => '?').join(', ')})` : ''
    const indexed = this.database.prepare(`
      SELECT conversation_id FROM conversation_index
      WHERE conversation_id LIKE 'codex:%'${workspaceCondition}
    `).all(...ids) as unknown as Array<{ conversation_id: string }>
    this.transaction(() => {
      for (const row of indexed) {
        this.deleteChunks(row.conversation_id)
        this.database.prepare('DELETE FROM conversation_index WHERE conversation_id = ?').run(row.conversation_id)
      }
      this.database.prepare(`DELETE FROM workspace_memories WHERE source_conversation_id LIKE 'codex:%'${workspaceCondition}`).run(...ids)
    })
  }

  private deleteChunks(id: string): void {
    this.database.prepare(`
      INSERT INTO conversation_fts(conversation_fts, rowid, search_text)
      SELECT 'delete', rowid, search_text FROM conversation_chunks WHERE conversation_id = ?
    `).run(id)
    this.database.prepare('DELETE FROM conversation_chunks WHERE conversation_id = ?').run(id)
  }

  private transaction(run: () => void): void {
    this.database.exec('BEGIN IMMEDIATE')
    try {
      run()
      this.database.exec('COMMIT')
    } catch (error) {
      this.database.exec('ROLLBACK')
      throw error
    }
  }
}
