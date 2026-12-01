import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Conversation } from '@shared/types'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({ app: { getPath: () => state.userData } }))

import { astraConversationRoot, readAstraConversationSnapshot, saveAstraConversationSnapshot } from '../src/main/astra-conversations'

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
    const snapshot = await readAstraConversationSnapshot(file)

    expect(file.startsWith(`${astraConversationRoot()}${path.sep}`)).toBe(true)
    expect(snapshot?.messages).toEqual(conversation.messages)
    expect(JSON.parse(await readFile(file, 'utf8')).source).toBe('astra')
  })

  it('refuses to read a snapshot outside the desktop directory', async () => {
    const outside = path.join(state.userData, '..', 'outside.json')
    expect(await readAstraConversationSnapshot(outside)).toBeNull()
  })
})
