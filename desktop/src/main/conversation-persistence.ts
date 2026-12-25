import type { Conversation } from '@shared/types'
import { astraConversationPath, conversationRecoveryHint, isAstraConversationPath, readAstraConversationSnapshot, saveAstraConversationSnapshot } from './astra-conversations'
import { migrateCodexWorkspacePaths, readCodexConversationSnapshot, recoverCodexImportMetadata } from './codex-import'
import { extendConversationFromJournal, findAstraJournal, isAstraJournalPath, readAstraJournal } from './journal'
import { markMissingCheckpointAnchors, restoreCheckpointMessageIds } from './task-checkpoints'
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
      const runtimeId = conversation.runtimeId || conversation.id
      // A resend may leave checkpoints from a longer transcript under a different thread.
      const checkpointMinimum = conversation.branchSeed ? 0 : Math.max(0, ...(conversation.checkpoints || [])
        .filter((checkpoint) => !checkpoint.runtimeId || checkpoint.runtimeId === runtimeId)
        .map((checkpoint) => checkpoint.messageCount))
      const recordedCount = conversation.snapshotMessageCount
      const minimumMessages = Math.max(
        recordedCount ?? Math.max(conversation.messageCount ?? 0, checkpointMinimum),
        conversation.messages.length,
      )
      const hasKnownHistory = minimumMessages > 0
        || Boolean(conversation.checkpoints?.length || conversation.contextSeeded || conversation.branchSeed)
      const previous = result.kind === 'found' && result.snapshot.id === conversation.id ? result.snapshot : undefined
      const isIncomplete = (messages: Conversation['messages']) => {
        if (messages.length === 0) return hasKnownHistory
        if (messages.length >= minimumMessages) return false
        // Legacy checkpoint totals can include deleted drafts. A shorter journal-only snapshot
        // may have been written by an older recovery, but keep other valid legacy snapshots.
        return recordedCount !== undefined
          || messages.every((message, index) => message.id === `${runtimeId}-${index + 1}-${message.role}`)
      }
      let partialJournal = false
      if (result.kind === 'missing' || (previous && isIncomplete(previous.messages))) {
        try {
          const journalPath = conversation.sourcePath && isAstraJournalPath(conversation.sourcePath)
            ? conversation.sourcePath
            : await findAstraJournal(runtimeId)
          const journal = journalPath ? await readAstraJournal(journalPath, { strict: true, includeEmptySession: true }) : null
          const recovered = journal?.id === runtimeId ? journal : null
          const locallyEmpty = !hasKnownHistory && (
            recordedCount === 0
            || (!conversation.sourcePath && !conversation.runtimeId)
            || (recovered?.messages.length === 0
              && conversation.sourcePath && isAstraConversationPath(conversation.sourcePath)
              && (conversation.title === 'New conversation' || conversation.createdAt === conversation.updatedAt))
          )
          const messages = previous?.messages.length
            ? structuredClone(previous.messages)
            : recovered?.messages || []
          const candidate = { ...conversation, ...previous, messages, id: conversation.id }
          if (previous?.messages.length && recovered) {
            extendConversationFromJournal(candidate, recovered)
          } else if (recovered?.messages.length) {
            candidate.createdAt = recovered.createdAt
            candidate.updatedAt = recovered.updatedAt
            candidate.model = recovered.model
            if (candidate.title === 'New conversation') candidate.title = recovered.title
          }
          partialJournal = Boolean(recovered && recovered.messages.length > 0 && messages.length < minimumMessages)
          if ((recovered && messages.length > 0 && messages.length >= minimumMessages)
            || (locallyEmpty && messages.length === 0 && (!journalPath || recovered))) {
            if (recovered && messages.length) await restoreCheckpointMessageIds(candidate, runtimeId)
            snapshotPath = await saveAstraConversationSnapshot(candidate, previous ? { recoveryBase: previous } : 'if-missing')
            result = await readAstraConversationSnapshot(snapshotPath)
          }
        } catch {
          // Recovery can be retried when the journal or backup becomes readable.
        }
      }
      if (result.kind !== 'found' || result.snapshot.id !== conversation.id
        || isIncomplete(result.snapshot.messages) || result.snapshot.messages.length < conversation.messages.length) {
        conversation.snapshotReadError = partialJournal
          ? 'CLI 日志尚未补齐，已有文件已保留。请补齐日志或恢复本地快照，再重试读取。'
          : conversationRecoveryHint
        continue
      }
      delete conversation.snapshotReadError
      conversation.sourcePath = snapshotPath
      this.applySnapshot(conversation, result.snapshot)
      conversation.snapshotMessageCount = conversation.messages.length
      markMissingCheckpointAnchors(conversation)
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
    const messageCount = conversation.messages.length
    const file = await saveAstraConversationSnapshot(conversation)
    if (conversation.source === 'codex') conversation.astraSnapshotPath = file
    else {
      conversation.sourcePath = file
      conversation.snapshotMessageCount = messageCount
    }
    if (searchable) this.onConversationReadOrSaved?.(searchable)
  }
}
