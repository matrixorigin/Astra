import type { Conversation } from '@shared/types'
import { astraConversationPath, conversationRecoveryHint, isAstraConversationPath, readAstraConversationSnapshot, saveAstraConversationSnapshot } from './astra-conversations'
import { migrateCodexWorkspacePaths, readCodexConversationSnapshot, recoverCodexImportMetadata } from './codex-import'
import { findAstraJournal, isAstraJournalPath, readAstraJournal } from './journal'
import type { DesktopStore } from './store'

export class ConversationPersistence {
  private readonly hydratedAstra = new Set<string>()
  private readonly hydratedCodex = new Set<string>()
  private recoveredImport = false
  private hydration: Promise<void> | undefined

  constructor(
    private readonly store: DesktopStore,
    private readonly isBusy: (conversationId: string) => boolean,
    private readonly onConversationReadOrSaved?: (conversation: Conversation) => void,
  ) {}

  async recoverImportedWorkspaces(): Promise<void> {
    if (this.recoveredImport) return
    this.recoveredImport = true
    const data = await this.store.load()
    const recovered = await recoverCodexImportMetadata(data)
    const migrated = await migrateCodexWorkspacePaths(data)
    if (recovered || migrated) await this.store.save()
  }

  resetImportRecovery(): void {
    this.recoveredImport = false
  }

  forget(id: string): void {
    this.hydratedAstra.delete(id)
    this.hydratedCodex.delete(id)
  }

  hydrate(): Promise<void> {
    this.hydration ??= this.hydrateConversations().finally(() => { this.hydration = undefined })
    return this.hydration
  }

  private async hydrateConversations(): Promise<void> {
    const data = await this.store.load()
    for (const conversation of [...data.conversations, ...data.subagents]) {
      if (this.isBusy(conversation.id)) continue
      if (conversation.source === 'codex') {
        if (this.hydratedCodex.has(conversation.id)) continue
        const local = await readAstraConversationSnapshot(conversation.astraSnapshotPath || astraConversationPath(conversation.id))
        if (local.kind === 'unreadable' || (local.kind === 'found' && local.snapshot.id !== conversation.id)) {
          conversation.snapshotReadError = conversationRecoveryHint
          continue
        }
        delete conversation.snapshotReadError
        if (local.kind === 'found') {
          this.applySnapshot(conversation, local.snapshot)
          conversation.astraSnapshotPath ||= astraConversationPath(conversation.id)
          this.hydratedCodex.add(conversation.id)
          this.onConversationReadOrSaved?.(conversation)
          continue
        }
        if (!conversation.sourcePath) continue
        const snapshot = await readCodexConversationSnapshot(conversation.sourcePath)
        if (!snapshot) {
          conversation.snapshotReadError = conversationRecoveryHint
          continue
        }
        conversation.messages = snapshot.messages
        conversation.title = conversation.titleOverride || snapshot.title
        conversation.model = snapshot.model
        conversation.createdAt = snapshot.createdAt
        conversation.updatedAt = snapshot.updatedAt
        this.hydratedCodex.add(conversation.id)
        this.onConversationReadOrSaved?.(conversation)
        continue
      }
      if (this.hydratedAstra.has(conversation.id)) continue
      let snapshotPath = conversation.sourcePath && isAstraConversationPath(conversation.sourcePath)
        ? conversation.sourcePath
        : astraConversationPath(conversation.id)
      let result = await readAstraConversationSnapshot(snapshotPath)
      const hasKnownHistory = (conversation.messageCount ?? 0) > 0
        || Boolean(conversation.checkpoints?.length || conversation.contextSeeded || conversation.branchSeed)
      const emptyReplacement = result.kind === 'found' && result.snapshot.id === conversation.id
        && result.snapshot.messages.length === 0 && hasKnownHistory
      if (result.kind === 'missing' || emptyReplacement) {
        try {
          const journalPath = conversation.sourcePath && isAstraJournalPath(conversation.sourcePath)
            ? conversation.sourcePath
            : await findAstraJournal(conversation.runtimeId || conversation.id)
          const journal = journalPath ? await readAstraJournal(journalPath, { strict: true }) : null
          // The workspace index strips messages, so an empty index entry is not proof of an empty chat.
          if (!journal && conversation.messages.length === 0 && (hasKnownHistory || conversation.sourcePath || conversation.runtimeId)) {
            conversation.snapshotReadError = conversationRecoveryHint
            continue
          }
          snapshotPath = await saveAstraConversationSnapshot(journal ? {
            ...conversation,
            title: journal.title,
            model: journal.model,
            createdAt: journal.createdAt,
            updatedAt: journal.updatedAt,
            messages: journal.messages,
          } : conversation, emptyReplacement ? 'recover-empty' : 'if-missing')
          result = await readAstraConversationSnapshot(snapshotPath)
        } catch {
          result = { kind: 'unreadable' }
        }
      }
      if (result.kind !== 'found' || result.snapshot.id !== conversation.id) {
        conversation.snapshotReadError = conversationRecoveryHint
        continue
      }
      delete conversation.snapshotReadError
      if (result.snapshot.messages.length < conversation.messages.length) continue
      conversation.sourcePath = snapshotPath
      this.applySnapshot(conversation, result.snapshot)
      this.hydratedAstra.add(conversation.id)
      this.onConversationReadOrSaved?.(conversation)
    }
  }

  private applySnapshot(conversation: Conversation, snapshot: Pick<Conversation, 'messages' | 'title' | 'model' | 'createdAt' | 'updatedAt'>): void {
    conversation.messages = snapshot.messages
    conversation.model = snapshot.model
    conversation.createdAt = snapshot.createdAt
    conversation.updatedAt = snapshot.updatedAt
    if (conversation.source === 'codex' || !conversation.title || conversation.title === 'New conversation') {
      conversation.title = snapshot.title
    }
    if (conversation.titleOverride) conversation.title = conversation.titleOverride
  }

  async save(conversation: Conversation): Promise<void> {
    if (conversation.snapshotReadError) throw new Error(conversation.snapshotReadError)
    // Search must see the text and metadata captured by this save, even when the next save has started.
    const searchable = this.onConversationReadOrSaved && {
      ...conversation,
      messages: conversation.messages.map((message) => ({ ...message })),
    }
    const file = await saveAstraConversationSnapshot(conversation)
    if (conversation.source === 'codex') conversation.astraSnapshotPath = file
    else conversation.sourcePath = file
    if (searchable) this.onConversationReadOrSaved?.(searchable)
  }
}
