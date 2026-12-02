import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : os.tmpdir() },
}))

import { ConversationPersistence } from '../src/main/conversation-persistence'
import { normalizeEmptyConversations } from '../src/main/conversation-context'
import { DesktopStore } from '../src/main/store'

describe('Codex conversation persistence', () => {
  let root = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-codex-persistence-'))
    state.userData = path.join(root, 'user-data')
  })

  afterEach(async () => {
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
})
