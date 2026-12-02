import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Conversation } from '@shared/types'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({ app: { getPath: () => state.userData } }))

import { astraConversationPath, astraConversationRoot, readAstraConversationSnapshot, saveAstraConversationSnapshot } from '../src/main/astra-conversations'
import { ConversationPersistence } from '../src/main/conversation-persistence'
import { DesktopStore } from '../src/main/store'

describe('Astra conversation snapshots', () => {
  beforeEach(async () => {
    state.userData = await mkdtemp(path.join(os.tmpdir(), 'astra-conversations-'))
  })

  afterEach(async () => {
    await rm(state.userData, { recursive: true, force: true })
  })

  it('stores and reads conversation messages under the desktop user data directory', async () => {
    const conversation: Conversation = {
      id: 'session-1',
      workspaceId: 'workspace-1',
      title: 'Snapshot title',
      model: 'test-model',
      createdAt: '2026-11-26T00:00:00.000Z',
      updatedAt: '2026-11-26T00:01:00.000Z',
      source: 'astra',
      messages: [{
        id: 'message-1',
        role: 'user',
        text: 'Hello',
        createdAt: '2026-11-26T00:00:00.000Z',
        status: 'completed',
        tools: [],
      }],
    }

    const file = await saveAstraConversationSnapshot(conversation)
    const result = await readAstraConversationSnapshot(file)
    const snapshot = result.kind === 'found' ? result.snapshot : null

    expect(file.startsWith(`${astraConversationRoot()}${path.sep}`)).toBe(true)
    expect(snapshot?.messages).toEqual(conversation.messages)
    expect(JSON.parse(await readFile(file, 'utf8')).source).toBe('astra')
  })

  it('refuses to read a snapshot outside the desktop directory', async () => {
    const outside = path.join(state.userData, '..', 'outside.json')
    expect(await readAstraConversationSnapshot(outside)).toEqual({ kind: 'unreadable' })
  })

  it('preserves a damaged conversation, loads its neighbor, and recovers after a backup is restored', async () => {
    const now = '2026-12-02T00:00:00.000Z'
    const entry = (id: string): Conversation => ({
      id, workspaceId: 'project', title: id, model: 'test', messages: [], createdAt: now, updatedAt: now,
    })
    const damaged = entry('damaged')
    const healthy = entry('healthy')
    const message = { id: 'note', role: 'user', text: 'Keep this conversation', createdAt: now, status: 'completed', tools: [] } as const
    healthy.sourcePath = await saveAstraConversationSnapshot({ ...healthy, messages: [{ ...message, tools: [] }] })
    const badPath = astraConversationPath(damaged.id)
    damaged.sourcePath = badPath
    const originalBytes = '{"version":1,"messages":['
    await writeFile(badPath, originalBytes)
    await writeFile(path.join(state.userData, 'workspace.json'), JSON.stringify({
      conversations: [damaged, healthy],
      workspaces: [{ id: 'project', path: state.userData, name: 'Project' }],
      settings: { activeConversationId: damaged.id, activeWorkspaceId: 'project', model: 'test', permissionMode: 'prompt' },
    }))

    const store = new DesktopStore()
    const persistence = new ConversationPersistence(store, () => false)
    await persistence.hydrate()
    const [problem, neighbor] = store.getCurrent().conversations
    expect(problem.snapshotReadError).toContain('原文件已保留')
    expect(neighbor.messages[0].text).toBe(message.text)
    await expect(persistence.save(problem)).rejects.toThrow('原文件已保留')
    await expect(saveAstraConversationSnapshot(problem)).rejects.toThrow('原文件已保留')
    expect(await readFile(badPath, 'utf8')).toBe(originalBytes)

    const backup = JSON.parse(await readFile(healthy.sourcePath, 'utf8'))
    await writeFile(badPath, JSON.stringify({ ...backup, id: damaged.id }))
    await persistence.hydrate()
    expect(problem.snapshotReadError).toBeUndefined()
    expect(problem.messages[0].text).toBe(message.text)
  })

  it('treats structurally invalid messages as unreadable', async () => {
    const now = '2026-12-02T00:00:00.000Z'
    const id = 'invalid-message'
    const file = astraConversationPath(id)
    await mkdir(astraConversationRoot(), { recursive: true })
    await writeFile(file, JSON.stringify({
      version: 1, source: 'astra', id, title: 'An older title', model: 'test', createdAt: now, updatedAt: now, messages: [null],
    }))
    expect(await readAstraConversationSnapshot(file)).toEqual({ kind: 'unreadable' })
  })

  it('distinguishes a missing file from an I/O failure', async () => {
    const file = astraConversationPath('unreadable')
    expect(await readAstraConversationSnapshot(file)).toEqual({ kind: 'missing' })
    await mkdir(file, { recursive: true })
    expect(await readAstraConversationSnapshot(file)).toEqual({ kind: 'unreadable' })
  })
})
