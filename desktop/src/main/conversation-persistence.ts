import type { Conversation } from '@shared/types'
import { readAstraConversationSnapshot, saveAstraConversationSnapshot } from './astra-conversations'
import { migrateCodexWorkspacePaths, readCodexConversationSnapshot, recoverCodexImportMetadata } from './codex-import'
import { findAstraJournal, isAstraJournalPath, readAstraJournal } from './journal'
import type { DesktopStore } from './store'

export class ConversationPersistence {
  private readonly hydratedAstra = new Set<string>()
  private readonly hydratedCodex = new Set<string>()
  private recoveredImport = false

  constructor(
    private readonly store: DesktopStore,
    private readonly isBusy: (conversationId: string) => boolean,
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

  async hydrate(): Promise<void> {
    const data = await this.store.load()
    for (const conversation of [...data.conversations, ...data.subagents]) {
      if (this.isBusy(conversation.id)) continue
      if (conversation.source === 'codex') {
        if (this.hydratedCodex.has(conversation.id)) continue
        const astraSnapshot = conversation.astraSnapshotPath
          ? await readAstraConversationSnapshot(conversation.astraSnapshotPath)
          : null
        if (astraSnapshot) {
          conversation.messages = astraSnapshot.messages
          conversation.title = conversation.titleOverride || astraSnapshot.title
          conversation.model = astraSnapshot.model
          conversation.createdAt = astraSnapshot.createdAt
          conversation.updatedAt = astraSnapshot.updatedAt
          this.hydratedCodex.add(conversation.id)
          continue
        }
        if (!conversation.sourcePath) continue
        const snapshot = await readCodexConversationSnapshot(conversation.sourcePath)
        if (!snapshot) continue
        conversation.messages = snapshot.messages
        conversation.title = conversation.titleOverride || snapshot.title
        conversation.model = snapshot.model
        conversation.createdAt = snapshot.createdAt
        conversation.updatedAt = snapshot.updatedAt
        this.hydratedCodex.add(conversation.id)
        continue
      }
      if (this.hydratedAstra.has(conversation.id)) continue
      let snapshotPath = conversation.sourcePath || ''
      let snapshot = snapshotPath ? await readAstraConversationSnapshot(snapshotPath) : null
      if (!snapshot) {
        const journalPath = conversation.sourcePath && isAstraJournalPath(conversation.sourcePath)
          ? conversation.sourcePath
          : await findAstraJournal(conversation.id)
        const journal = journalPath ? await readAstraJournal(journalPath) : null
        snapshot = journal
          ? {
              version: 1 as const,
              source: 'astra' as const,
              id: journal.id,
              title: journal.title,
              model: journal.model,
              createdAt: journal.createdAt,
              updatedAt: journal.updatedAt,
              messages: journal.messages,
            }
          : {
              version: 1 as const,
              source: 'astra' as const,
              id: conversation.id,
              title: conversation.title,
              model: conversation.model,
              createdAt: conversation.createdAt,
              updatedAt: conversation.updatedAt,
              messages: conversation.messages,
            }
        snapshotPath = await saveAstraConversationSnapshot({ ...conversation, ...snapshot })
      }
      if (!snapshot || snapshot.messages.length < conversation.messages.length) continue
      conversation.sourcePath = snapshotPath
      conversation.messages = snapshot.messages
      conversation.model = snapshot.model
      conversation.createdAt = snapshot.createdAt
      conversation.updatedAt = snapshot.updatedAt
      if (!conversation.title || conversation.title === 'New conversation') conversation.title = snapshot.title
      if (conversation.titleOverride) conversation.title = conversation.titleOverride
      this.hydratedAstra.add(conversation.id)
    }
  }

  async save(conversation: Conversation): Promise<void> {
    const file = await saveAstraConversationSnapshot(conversation)
    if (conversation.source === 'codex') conversation.astraSnapshotPath = file
    else conversation.sourcePath = file
  }
}
