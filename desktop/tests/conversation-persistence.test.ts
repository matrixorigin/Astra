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

  it.each(['missing snapshot and journal', 'missing snapshot with only a CLI header', 'previous empty replacement'])(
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
          createdAt: now, updatedAt: now, kind: 'manual', status: 'completed', label: 'Original checkpoint', messageCount: 2,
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
      const history = JSON.stringify({
        type: 'turn', ts: now, user_input: 'Original question', assistant_output: 'Original answer',
      })
      await writeFile(journal, history)
      const restartedStore = new DesktopStore()
      await new ConversationPersistence(restartedStore, () => false).hydrate()
      const recovered = restartedStore.getCurrent().conversations[0]
      expect(recovered.snapshotReadError).toBeUndefined()
      expect(recovered.messages.map((message) => message.text)).toEqual(['Original question', 'Original answer'])
      expect(recovered.checkpoints?.[0].id).toBe('old-checkpoint')
      expect(await readAstraConversationSnapshot(snapshotPath)).toMatchObject({
        kind: 'found', snapshot: { messages: [expect.objectContaining({ text: 'Original question' }), expect.objectContaining({ text: 'Original answer' })] },
      })
      expect(await readFile(journal, 'utf8')).toBe(history)
    },
  )
})
