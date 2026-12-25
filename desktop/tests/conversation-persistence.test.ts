import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : os.tmpdir() },
}))

import type { Conversation } from '@shared/types'
import { astraConversationPath, readAstraConversationSnapshot, saveAstraConversationSnapshot } from '../src/main/astra-conversations'
import { ConversationPersistence } from '../src/main/conversation-persistence'
import { checkpointHistory, saveTaskCheckpointMessage } from '../src/main/task-checkpoints'
import { normalizeEmptyConversations } from '../src/main/conversation-context'
import { DesktopStore } from '../src/main/store'

describe('conversation persistence', () => {
  let root = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-codex-persistence-'))
    state.userData = path.join(root, 'user-data')
  })

  afterEach(async () => {
    vi.unstubAllEnvs()
    await rm(root, { recursive: true, force: true })
  })

  it('keeps an unreadable Codex conversation available for recovery', async () => {
    const sourcePath = path.join(state.userData, 'imports', 'codex', 'conversations', 'broken.json')
    await mkdir(path.dirname(sourcePath), { recursive: true })
    await writeFile(sourcePath, '{"source":')
    await writeFile(path.join(state.userData, 'workspace.json'), JSON.stringify({
      workspaces: [{ id: 'workspace', path: root, name: 'project' }],
      conversations: [{
        id: 'codex:broken', workspaceId: 'workspace', title: 'Broken import', model: 'test',
        messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
        source: 'codex', sourcePath,
      }],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: 'codex:broken' },
    }))
    const store = new DesktopStore()
    const persistence = new ConversationPersistence(store, () => false)

    await persistence.hydrate()
    const damaged = store.getCurrent().conversations[0]
    expect(damaged.snapshotReadError).toContain('原文件已保留')
    expect(normalizeEmptyConversations(store.getCurrent().conversations, store.getCurrent().settings, new Set()).conversations).toHaveLength(1)
    expect(await readFile(sourcePath, 'utf8')).toBe('{"source":')

    const now = new Date().toISOString()
    await writeFile(sourcePath, JSON.stringify({
      source: 'codex', sourceId: 'broken', workspacePath: root, title: 'Recovered', model: 'test',
      createdAt: now, updatedAt: now,
      messages: [{ id: 'message', role: 'user', text: 'Recovered text', createdAt: now, status: 'completed', tools: [] }],
    }))
    await persistence.hydrate()
    expect(store.getCurrent().conversations[0].snapshotReadError).toBeUndefined()
    expect(store.getCurrent().conversations[0].messages[0].text).toBe('Recovered text')
  })

  it.each(['unreadable', 'malformed', 'missing previously known'])('retries a %s Astra journal without writing an empty snapshot', async (failure) => {
    const cliRoot = path.join(root, 'astra')
    vi.stubEnv('ASTRA_LOCAL_STATE_ROOT', cliRoot)
    const journalDir = path.join(cliRoot, 'sessions', 'v1', 'users', 'fixture', 'sessions')
    const journal = path.join(journalDir, 'runtime.jsonl')
    const now = new Date().toISOString()
    await mkdir(journalDir, { recursive: true })
    await mkdir(state.userData, { recursive: true })
    if (failure === 'unreadable') await mkdir(journal)
    if (failure === 'malformed') await writeFile(journal, '{malformed')
    await writeFile(path.join(state.userData, 'workspace.json'), JSON.stringify({
      workspaces: [{ id: 'workspace', path: root, name: 'project' }],
      conversations: [{
        id: 'desktop', runtimeId: 'runtime', workspaceId: 'workspace', title: 'CLI history',
        model: 'test', messages: [], createdAt: now, updatedAt: now, source: 'astra', sourcePath: journal,
      }],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: 'desktop' },
    }))
    const firstStore = new DesktopStore()
    const first = new ConversationPersistence(firstStore, () => false)
    await first.hydrate()
    expect(firstStore.getCurrent().conversations[0].snapshotReadError).toContain('原文件已保留')
    const desktopSnapshot = path.join(state.userData, 'conversations', 'astra', 'desktop.json')
    await expect(readFile(desktopSnapshot, 'utf8')).rejects.toMatchObject({ code: 'ENOENT' })

    if (failure === 'unreadable') await rm(journal, { recursive: true })
    const history = JSON.stringify({ type: 'turn', ts: now, user_input: 'Original', assistant_output: 'Recovered' })
    await writeFile(journal, history)
    const restartedStore = new DesktopStore()
    await new ConversationPersistence(restartedStore, () => false).hydrate()
    expect(restartedStore.getCurrent().conversations[0]).toMatchObject({
      messages: [expect.objectContaining({ text: 'Original' }), expect.objectContaining({ text: 'Recovered' })],
    })
    expect(restartedStore.getCurrent().conversations[0].snapshotReadError).toBeUndefined()
    expect(await readFile(journal, 'utf8')).toBe(history)
  })

  it.each([
    'missing snapshot and journal', 'missing snapshot with only a CLI header', 'previous empty replacement',
    'only part of the journal', 'previous partial replacement', 'ambiguous checkpoint',
  ])(
    'recovers native history after restart with %s',
    async (initialState) => {
      const cliRoot = path.join(root, 'astra')
      vi.stubEnv('ASTRA_LOCAL_STATE_ROOT', cliRoot)
      const journal = path.join(cliRoot, 'sessions', 'v1', 'users', 'fixture', 'sessions', 'original-runtime.jsonl')
      const now = '2026-12-02T00:00:00.000Z'
      const native: Conversation = {
        id: 'native-desktop', runtimeId: 'original-runtime', workspaceId: 'workspace',
        title: 'Native conversation', model: 'test', createdAt: now, updatedAt: now,
        messages: [], source: 'astra', sourcePath: astraConversationPath('native-desktop'),
        checkpoints: [{
          id: 'old-checkpoint', conversationId: 'native-desktop', messageId: 'old-answer',
          createdAt: now, updatedAt: now, kind: 'manual', status: 'completed', label: 'Original checkpoint', messageCount: 4,
        }],
      }
      const fresh: Conversation = {
        id: 'new-desktop', workspaceId: 'workspace', title: 'New conversation',
        model: 'test', createdAt: now, updatedAt: now, messages: [], source: 'astra',
      }
      const snapshotPath = astraConversationPath(native.id)
      await mkdir(state.userData, { recursive: true })
      await mkdir(path.dirname(journal), { recursive: true })
      if (initialState === 'previous empty replacement') await saveAstraConversationSnapshot(native)
      if (initialState === 'missing snapshot with only a CLI header') {
        await writeFile(journal, JSON.stringify({ type: 'session_start', session_id: native.runtimeId, ts: now }))
      }
      const finalAnswer = initialState === 'ambiguous checkpoint' ? 'First answer' : 'Original answer'
      const checkpoint = native.checkpoints![0]
      checkpoint.runtimeId = native.runtimeId
      checkpoint.messageSnapshotPath = await saveTaskCheckpointMessage(checkpoint.id, {
        id: 'old-answer', role: 'assistant', text: finalAnswer, createdAt: now, status: 'completed', tools: [],
      })
      const firstTurn = JSON.stringify({ type: 'turn', ts: now, user_input: 'First question', assistant_output: 'First answer' })
      if (initialState === 'only part of the journal' || initialState === 'previous partial replacement') {
        await writeFile(journal, firstTurn)
      }
      if (initialState === 'previous partial replacement') {
        await saveAstraConversationSnapshot({ ...native, messages: [
          { id: 'original-runtime-1-user', role: 'user', text: 'First question', createdAt: now, status: 'completed', tools: [] },
          { id: 'original-runtime-2-assistant', role: 'assistant', text: 'First answer', createdAt: now, status: 'completed', tools: [] },
        ] })
      }
      const originalSnapshot = await readAstraConversationSnapshot(snapshotPath)
      await writeFile(path.join(state.userData, 'workspace.json'), JSON.stringify({
        workspaces: [{ id: 'workspace', path: root, name: 'project' }],
        conversations: [native, fresh],
        settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: native.id },
      }))
      const store = new DesktopStore()
      const persistence = new ConversationPersistence(store, () => false)
      await persistence.hydrate()
      const [pending, newConversation] = store.getCurrent().conversations
      expect(pending.snapshotReadError).toContain('重试读取')
      expect(pending.checkpoints?.[0].id).toBe('old-checkpoint')
      expect(await readAstraConversationSnapshot(snapshotPath)).toEqual(originalSnapshot)
      expect(newConversation.snapshotReadError).toBeUndefined()
      expect(await readAstraConversationSnapshot(astraConversationPath(fresh.id))).toMatchObject({
        kind: 'found', snapshot: { messages: [] },
      })

      await store.save()
      const history = [firstTurn, JSON.stringify({
        type: 'turn', ts: now, user_input: 'Original question', assistant_output: finalAnswer,
      })].join('\n')
      await writeFile(journal, history)
      const restartedStore = new DesktopStore()
      const restarted = new ConversationPersistence(restartedStore, () => false)
      await restarted.hydrate()
      await restartedStore.save()
      const nextStore = new DesktopStore()
      await new ConversationPersistence(nextStore, () => false).hydrate()
      const recovered = nextStore.getCurrent().conversations[0]
      expect(recovered.snapshotReadError).toBeUndefined()
      expect(recovered.messages.map((message) => message.text)).toEqual(['First question', 'First answer', 'Original question', finalAnswer])
      const recoveredCheckpoint = recovered.checkpoints![0]
      expect(recoveredCheckpoint.id).toBe(checkpoint.id)
      if (initialState === 'ambiguous checkpoint') {
        expect(recoveredCheckpoint.unavailableReason).toContain('无法与恢复后的消息确认对应关系')
        await expect(checkpointHistory(recovered, recoveredCheckpoint)).rejects.toThrow(recoveredCheckpoint.unavailableReason!)
      } else {
        expect(recoveredCheckpoint.unavailableReason).toBeUndefined()
        const restoredHistory = await checkpointHistory(recovered, recoveredCheckpoint)
        expect(restoredHistory.map((message) => message.text)).toEqual(recovered.messages.map((message) => message.text))
        expect(restoredHistory.at(-1)?.id).toBe('old-answer')
        expect(recovered.messages.at(-1)?.checkpointIds).toEqual([checkpoint.id])
      }
      if (initialState === 'previous partial replacement') {
        expect(recovered.messages.slice(0, 2).map((message) => message.id)).toEqual(['original-runtime-1-user', 'original-runtime-2-assistant'])
      }
      expect(await readFile(journal, 'utf8')).toBe(history)
    },
  )

  it('opens a valid desktop snapshot after cancelling a draft counted by an old checkpoint', async () => {
    const now = '2026-12-02T00:00:00.000Z'
    const conversation: Conversation = {
      id: 'after-cancel', workspaceId: 'workspace', title: 'After cancelling a draft', model: 'test',
      createdAt: now, updatedAt: now, source: 'astra',
      messages: [{ id: 'answer', role: 'assistant', text: 'Previous answer', createdAt: now, status: 'completed', tools: [] }],
      checkpoints: [{
        id: 'before-cancel', conversationId: 'after-cancel', messageId: 'answer', createdAt: now, updatedAt: now,
        kind: 'turn_completed', label: 'Previous checkpoint', status: 'completed', messageCount: 2,
      }],
    }
    await saveAstraConversationSnapshot(conversation)
    await writeFile(path.join(state.userData, 'workspace.json'), JSON.stringify({
      workspaces: [{ id: 'workspace', path: root, name: 'project' }],
      conversations: [{ ...conversation, messages: [] }],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: conversation.id },
    }))
    const store = new DesktopStore()
    await new ConversationPersistence(store, () => false).hydrate()
    const saved = store.getCurrent().conversations[0]
    expect(saved.snapshotReadError).toBeUndefined()
    expect(saved.snapshotMessageCount).toBe(1)
    expect(await checkpointHistory(saved, saved.checkpoints![0])).toEqual(conversation.messages)
  })

  it.each(['current', 'legacy'])('rebuilds a saved but unused %s conversation from its matching CLI header', async (format) => {
    const cliRoot = path.join(root, 'astra')
    vi.stubEnv('ASTRA_LOCAL_STATE_ROOT', cliRoot)
    const now = '2026-12-02T00:00:00.000Z'
    const fresh: Conversation = {
      id: 'empty-chat', workspaceId: 'workspace', title: 'New conversation',
      model: 'test', createdAt: now, updatedAt: now, messages: [], source: 'astra',
    }
    const snapshotPath = astraConversationPath(fresh.id)
    await mkdir(state.userData, { recursive: true })
    await writeFile(path.join(state.userData, 'workspace.json'), JSON.stringify({
      workspaces: [{ id: 'workspace', path: root, name: 'project' }],
      conversations: [fresh],
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: fresh.id },
    }))
    const originalStore = new DesktopStore()
    await new ConversationPersistence(originalStore, () => false).hydrate()
    const saved = originalStore.getCurrent().conversations[0]
    expect(saved.sourcePath).toBe(snapshotPath)
    expect(saved.snapshotMessageCount).toBe(0)
    if (format === 'legacy') delete saved.snapshotMessageCount
    await originalStore.save()
    await rm(snapshotPath)
    const journal = path.join(cliRoot, 'sessions', 'v1', 'users', 'fixture', 'sessions', fresh.id + '.jsonl')
    await mkdir(path.dirname(journal), { recursive: true })
    const header = JSON.stringify({ type: 'session_start', session_id: fresh.id, ts: now })
    await writeFile(journal, header)

    const store = new DesktopStore()
    const persistence = new ConversationPersistence(store, () => false)
    await persistence.hydrate()
    const restored = store.getCurrent().conversations[0]
    expect(restored.snapshotReadError).toBeUndefined()
    expect(restored.messages).toEqual([])
    expect(restored.title).toBe(fresh.title)
    expect(restored.model).toBe(fresh.model)
    restored.messages.push({ id: 'first', role: 'user', text: 'First message', createdAt: now, status: 'completed', tools: [] })
    await persistence.save(restored)
    expect(await readAstraConversationSnapshot(snapshotPath)).toMatchObject({
      kind: 'found', snapshot: { messages: [{ id: 'first', text: 'First message' }] },
    })
    expect(await readFile(journal, 'utf8')).toBe(header)
  })

})
