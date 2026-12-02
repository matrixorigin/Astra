import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mkdtemp, mkdir, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { CodexImportProgress, Conversation } from '@shared/types'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { importCodexSnapshot, migrateCodexWorkspacePaths, recoverCodexImportMetadata } from '../src/main/codex-import'
import { isCodexWorkspacePath } from '../src/main/codex-workspace'

describe('Codex import preservation', () => {
  let root = ''
  let codexHome = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-codex-preserve-'))
    state.userData = path.join(root, 'app')
    codexHome = path.join(root, 'codex')
    await mkdir(state.userData, { recursive: true })
    await mkdir(codexHome, { recursive: true })
    vi.stubEnv('CODEX_HOME', codexHome)
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    database.exec('create table threads (id text, title text, cwd text, model text, created_at integer, updated_at integer, rollout_path text, first_user_message text, preview text, archived integer)')
    database.close()
  })

  afterEach(async () => {
    vi.unstubAllEnvs()
    await rm(root, { recursive: true, force: true })
  })

  it('keeps previously imported conversations when the source database has no active rows', async () => {
    const imported: Conversation = {
      id: 'codex:old-import',
      workspaceId: 'workspace',
      title: 'Previously imported',
      model: 'test',
      messages: [{ id: 'message', role: 'user', text: 'Keep me', createdAt: new Date().toISOString(), tools: [] }],
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
      source: 'codex',
    }
    const data = {
      workspaces: [{ id: 'workspace', path: root, name: 'test' }],
      conversations: [imported],
      codexImport: null,
      restrictWorkspaces: false,
      deletedConversationIds: [],
    }
    await importCodexSnapshot(data, async () => {})
    expect(data.conversations.map((conversation) => conversation.id)).toEqual(['codex:old-import'])
  })

  it('imports active workspaces while removing archived workspaces', async () => {
    const allowed = path.join(root, 'sample-app')
    const disallowed = path.join(root, 'test1127')
    const archivedOnly = path.join(root, 'sci')
    await mkdir(allowed, { recursive: true })
    await mkdir(disallowed, { recursive: true })
    await mkdir(archivedOnly, { recursive: true })
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    const insert = database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
    const now = Date.now()
    insert.run('allowed-1', '允许导入', allowed, 'test', now, now, '', '允许导入', '', 0)
    insert.run('blocked-1', '不应导入', disallowed, 'test', now, now, '', '不应导入', '', 0)
    insert.run('archived-1', '已归档', archivedOnly, 'test', now, now, '', '已归档', '', 1)
    database.close()
    const data = {
      workspaces: [
        { id: 'blocked', name: 'test1127（Codex 快照）', path: path.join(state.userData, 'workspaces', 'codex', 'blocked'), managed: true, codexSourcePath: disallowed },
        { id: 'archived', name: 'sci（Codex 快照）', path: path.join(state.userData, 'workspaces', 'codex', 'archived'), managed: true, codexSourcePath: archivedOnly },
      ],
      conversations: [
        { id: 'codex:blocked-old', workspaceId: 'blocked', title: '旧异常会话', model: 'test', messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), source: 'codex' as const },
        { id: 'codex:archived-old', workspaceId: 'archived', title: '旧归档会话', model: 'test', messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), source: 'codex' as const, archivedAt: new Date().toISOString() },
      ],
      codexImport: null,
      deletedConversationIds: [] as string[],
      restrictWorkspaces: true,
      settings: { model: 'test', permissionMode: 'prompt' as const, activeWorkspaceId: 'blocked', activeConversationId: 'codex:blocked-old' },
    }

    const result = await importCodexSnapshot(data, async () => {})

    expect(result.imported).toBe(2)
    expect(data.conversations.map((conversation) => conversation.id)).toEqual(expect.arrayContaining(['codex:allowed-1', 'codex:blocked-1', 'codex:blocked-old']))
    expect(data.conversations.map((conversation) => conversation.id)).not.toContain('codex:archived-old')
    expect(data.workspaces).toHaveLength(2)
    const samplePath = await realpath(allowed)
    expect(data.workspaces.find((workspace) => workspace.name === 'sample-app')).toMatchObject({
      managed: true, path: samplePath, codexSourcePath: samplePath,
    })
    const existingWorkspace = data.workspaces.find((workspace) => workspace.id === 'blocked')
    expect(existingWorkspace).toMatchObject({ name: 'test1127', managed: true })
    expect(await realpath(existingWorkspace!.codexSourcePath!)).toBe(await realpath(disallowed))
    expect(data.settings.activeWorkspaceId).toBe('blocked')
  })

  it('reuses an existing native workspace and preserves its Astra conversations', async () => {
    const source = path.join(root, 'Sample Project')
    await mkdir(source, { recursive: true })
    const now = new Date().toISOString()
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
      .run('ata-1', '导入会话', source, 'test', Date.now(), Date.now(), '', '导入会话', '', 0)
    database.close()
    const data = {
      workspaces: [{ id: 'native', name: 'Sample Project', path: source }],
      conversations: [{
        id: 'astra:native', workspaceId: 'native', title: '原生会话', model: 'test', messages: [],
        createdAt: now, updatedAt: now, source: 'astra' as const,
      }],
      codexImport: null,
      restrictWorkspaces: true,
      deletedConversationIds: [] as string[],
      settings: { model: 'test', permissionMode: 'prompt' as const, activeWorkspaceId: 'native', activeConversationId: 'astra:native' },
    }

    await importCodexSnapshot(data, async () => {})

    expect(data.workspaces).toHaveLength(1)
    expect(data.workspaces[0]).toMatchObject({ id: 'native', name: 'Sample Project', path: source })
    expect(data.workspaces[0]).not.toHaveProperty('codexSourcePath')
    expect(data.conversations.map((conversation) => conversation.workspaceId)).toEqual([data.workspaces[0].id, data.workspaces[0].id])
    expect(data.conversations.find((conversation) => conversation.id === 'astra:native')?.title).toBe('原生会话')
  })

  it('imports snapshot history while retaining the original workspace and avoiding project writes', async () => {
    const source = path.join(root, 'project')
    const sessions = path.join(codexHome, 'sessions')
    await mkdir(source, { recursive: true })
    await mkdir(sessions, { recursive: true })
    await writeFile(path.join(source, 'README.md'), 'source version\n')
    await mkdir(path.join(source, '.agents', 'skills', 'fixture'), { recursive: true })
    await writeFile(path.join(source, '.agents', 'skills', 'fixture', 'SKILL.md'), 'Workspace skill\n')
    const createdAt = new Date().toISOString()
    const rolloutPath = path.join(sessions, 'rollout.jsonl')
    await writeFile(rolloutPath, [
      JSON.stringify({ type: 'session_meta', timestamp: createdAt, payload: { id: 'thread-1', cwd: source } }),
      JSON.stringify({ type: 'response_item', timestamp: createdAt, payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: '继续修复项目' }] } }),
    ].join('\n'))
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview) values (?, ?, ?, ?, ?, ?, ?, ?, ?)')
      .run('thread-1', '继续修复项目', source, 'test', Date.now(), Date.now(), rolloutPath, '继续修复项目', '继续修复项目')
    database.close()
    const now = new Date().toISOString()
    const native: Conversation = {
      id: 'astra:native', workspaceId: 'native', title: 'Native', model: 'test', messages: [],
      createdAt: now, updatedAt: now, source: 'astra',
    }
    const data = {
      workspaces: [{ id: 'native', path: source, name: 'project' }],
      conversations: [native],
      codexImport: null,
      restrictWorkspaces: false,
      deletedConversationIds: [] as string[],
    }

    const result = await importCodexSnapshot(data, async () => {})
    const imported = data.conversations.find((conversation) => conversation.id === 'codex:thread-1')!
    const importedWorkspace = data.workspaces.find((workspace) => workspace.id === imported.workspaceId)!
    expect(result.imported).toBe(1)
    expect(importedWorkspace.path).toBe(source)
    expect(isCodexWorkspacePath(importedWorkspace.path)).toBe(false)
    expect(imported.messages[0].text).toBe('继续修复项目')
    await expect(readFile(path.join(source, '.astra', 'codex-skills-import.json'), 'utf8')).rejects.toMatchObject({ code: 'ENOENT' })
    expect(await readFile(path.join(source, 'README.md'), 'utf8')).toBe('source version\n')
    expect(data.workspaces.find((workspace) => workspace.id === 'native')?.path).toBe(source)
    expect(native.workspaceId).toBe('native')

    await writeFile(path.join(source, 'README.md'), 'new local version\n')
    await importCodexSnapshot(data, async () => {})
    expect(await readFile(path.join(importedWorkspace.path, 'README.md'), 'utf8')).toBe('new local version\n')
    const index = JSON.parse(await readFile(path.join(state.userData, 'imports', 'codex', 'conversation-index.json'), 'utf8')) as Array<{ workspacePath: string; codexSourcePath: string }>
    expect(index[0].workspacePath).toBe(importedWorkspace.path)
    expect(index[0].codexSourcePath).toBe(source)

    await rm(source, { recursive: true, force: true })
    expect(await recoverCodexImportMetadata(data)).toBe(true)
    expect(imported.resumeUnavailable).toBe(true)
    expect(imported.messages[0].text).toBe('继续修复项目')
    await mkdir(source)
    await importCodexSnapshot(data, async () => {})
    expect(imported.resumeUnavailable).toBe(false)
  })

  it('restores consolidated conversations from the read-only history database and imports archived sessions only on request', async () => {
    const source = path.join(root, 'history-project')
    await mkdir(source, { recursive: true })
    const history = new DatabaseSync(path.join(codexHome, 'thread_history_1.sqlite'))
    history.exec(`create table thread_items (
      thread_id text, turn_id text, item_id text, rollout_ordinal integer,
      created_at_ms integer, item_json text, item_type text, updated_at_ordinal integer
    )`)
    const insert = history.prepare('insert into thread_items values (?, ?, ?, ?, ?, ?, ?, ?)')
    const now = Date.now()
    insert.run('history-1', 'turn', 'user', 1, now, JSON.stringify({ type: 'userMessage', content: [{ type: 'input_text', text: '恢复这条历史' }] }), 'userMessage', 1)
    insert.run('history-1', 'turn', 'agent', 2, now + 1, JSON.stringify({ type: 'agentMessage', text: '历史内容已恢复' }), 'agentMessage', 2)
    insert.run('archived-1', 'turn', 'user', 1, now, JSON.stringify({ type: 'userMessage', content: [{ type: 'input_text', text: '归档内容' }] }), 'userMessage', 1)
    history.close()
    const state = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    const insertThread = state.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
    insertThread.run('history-1', '历史', source, 'test', now, now, '', '', '', 0)
    insertThread.run('archived-1', '归档', source, 'test', now, now, '', '', '', 1)
    state.close()
    const data = { workspaces: [], conversations: [] as Conversation[], codexImport: null, restrictWorkspaces: false, deletedConversationIds: [] as string[] }

    await importCodexSnapshot(data, async () => {})
    expect(data.conversations.map((conversation) => conversation.id)).toEqual(['codex:history-1'])
    expect(data.conversations[0].messages.map((message) => message.text)).toEqual(['恢复这条历史', '历史内容已恢复'])
    expect(data.codexImport?.fullConversations).toBe(1)
    expect(data.codexImport?.metadataOnlyConversations).toBe(0)

    await importCodexSnapshot(data, async () => {}, { includeArchived: true })
    expect(data.conversations.map((conversation) => conversation.id).sort()).toEqual(['codex:archived-1', 'codex:history-1'])
    expect(data.codexImport?.conversations).toBe(2)
  })

  it('clears the metadata-only marker after full history becomes available', async () => {
    const source = path.join(root, 'metadata-project')
    await mkdir(source, { recursive: true })
    const now = Date.now()
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
      .run('metadata-1', '元数据会话', source, 'test', now, now, '', '元数据会话', '', 0)
    database.close()
    const data = { workspaces: [], conversations: [] as Conversation[], codexImport: null, restrictWorkspaces: false, deletedConversationIds: [] as string[] }
    await importCodexSnapshot(data, async () => {})
    const indexPath = path.join(state.userData, 'imports', 'codex', 'conversation-index.json')
    expect(JSON.parse(await readFile(indexPath, 'utf8'))[0].metadataOnly).toBe(true)

    const history = new DatabaseSync(path.join(codexHome, 'thread_history_1.sqlite'))
    history.exec(`create table thread_items (
      thread_id text, turn_id text, item_id text, rollout_ordinal integer,
      created_at_ms integer, item_json text, item_type text, updated_at_ordinal integer
    )`)
    history.prepare('insert into thread_items values (?, ?, ?, ?, ?, ?, ?, ?)')
      .run('metadata-1', 'turn', 'user', 1, now, JSON.stringify({ type: 'userMessage', content: [{ type: 'input_text', text: '完整历史已到达' }] }), 'userMessage', 1)
    history.close()
    await importCodexSnapshot(data, async () => {})
    expect(JSON.parse(await readFile(indexPath, 'utf8'))[0].metadataOnly).toBe(false)
  })

  it('preserves dialogue as read-only when a workspace cannot be used', async () => {
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
      .run('failed-1', '失败', '/', 'test', Date.now(), Date.now(), '', '内容', '', 0)
    database.close()
    const data = { workspaces: [], conversations: [] as Conversation[], codexImport: null, restrictWorkspaces: false, deletedConversationIds: [] as string[] }
    const result = await importCodexSnapshot(data, async () => {})
    expect(result.failed).toBe(0)
    expect(result.unavailableWorkspaces).toBe(1)
    expect(result.conversations).toBe(1)
    expect(data.conversations[0]).toMatchObject({ id: 'codex:failed-1', resumeUnavailable: true })
  })

  it('imports only selected workspaces and preserves unselected conversations and resources', async () => {
    const selected = path.join(root, 'selected-project')
    const other = path.join(root, 'other-project')
    await mkdir(selected, { recursive: true })
    await mkdir(other, { recursive: true })
    const now = Date.now()
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    const insert = database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
    insert.run('selected-1', '选中项目', selected, 'test', now, now, '', '选中项目', '', 0)
    insert.run('other-1', '其他项目', other, 'test', now, now, '', '其他项目', '', 0)
    database.close()
    const data = {
      workspaces: [{ id: 'other', path: other, name: 'other-project', managed: true, codexSourcePath: other }],
      conversations: [{ id: 'codex:other-1', workspaceId: 'other', title: '保留其他会话', model: 'test', messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), source: 'codex' as const }],
      codexImport: null,
      restrictWorkspaces: true,
      deletedConversationIds: [] as string[],
      settings: { model: 'test', permissionMode: 'prompt' as const, activeWorkspaceId: 'other', activeConversationId: 'codex:other-1' },
    }
    const resources = { automations: false, memories: false, skills: false, mcpServers: false, plugins: false }
    const result = await importCodexSnapshot(data, async () => {}, { selectedWorkspaces: [selected], resources })

    expect(result.imported).toBe(1)
    expect(result.workspaces).toBe(1)
    expect(result.automations + result.memories + result.skills + result.mcpServers + result.plugins).toBe(0)
    expect(data.conversations.map((conversation) => conversation.id)).toEqual(expect.arrayContaining(['codex:selected-1', 'codex:other-1']))
    expect(data.workspaces).toHaveLength(2)
    const activeIds = JSON.parse(await readFile(path.join(state.userData, 'imports', 'codex', 'active-threads.json'), 'utf8'))
    expect(activeIds).toEqual(expect.arrayContaining(['selected-1', 'other-1']))

    const workspaceOnly = { workspaces: [], conversations: [] as Conversation[], codexImport: null, restrictWorkspaces: true, deletedConversationIds: [] as string[] }
    const workspaceResult = await importCodexSnapshot(workspaceOnly, async () => {}, { includeConversations: false, selectedWorkspaces: [selected], resources })
    expect(workspaceResult.conversations).toBe(0)
    expect(workspaceResult.workspaces).toBe(1)
    expect(workspaceOnly.conversations).toEqual([])
    expect(workspaceOnly.workspaces).toHaveLength(1)
  })

  it('reports real conversation, resource, and save progress', async () => {
    const source = path.join(root, 'progress-project')
    await mkdir(source, { recursive: true })
    const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    const insert = database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
    insert.run('progress-1', '第一条', source, 'test', Date.now(), Date.now(), '', '第一条', '', 0)
    insert.run('progress-2', '第二条', source, 'test', Date.now(), Date.now(), '', '第二条', '', 0)
    database.close()
    const data = { workspaces: [], conversations: [] as Conversation[], codexImport: null, restrictWorkspaces: false, deletedConversationIds: [] as string[] }
    const events: CodexImportProgress[] = []

    await importCodexSnapshot(data, async () => {}, {
      resources: { automations: false, memories: false, skills: false, mcpServers: false, plugins: false },
    }, (event) => events.push(event))

    expect(events[0]).toMatchObject({ phase: 'preparing', current: 0 })
    expect(events[0].total).toBeUndefined()
    const conversationEvents = events.filter((event) => event.phase === 'conversations')
    expect(conversationEvents.at(-1)).toMatchObject({ current: 2, total: 4, phaseCurrent: 2, phaseTotal: 2 })
    expect(events.find((event) => event.phase === 'resources' && event.phaseCurrent === 1)).toMatchObject({ current: 3, total: 4 })
    expect(events.at(-1)).toMatchObject({ phase: 'saving', current: 4, total: 4, phaseCurrent: 1, phaseTotal: 1 })
    expect(events.map((event) => event.current)).toEqual([...events.map((event) => event.current)].sort((a, b) => a - b))
  })

  it('reconciles orphan snapshots even when prior import metadata exists', async () => {
    const source = path.join(root, 'orphan-project')
    await mkdir(source, { recursive: true })
    const state = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
    state.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
      .run('orphan-1', '孤立快照', source, 'test', Date.now(), Date.now(), '', '', '', 0)
    state.close()
    const snapshotPath = path.join(root, 'app', 'imports', 'codex', 'conversations', 'orphan.json')
    await mkdir(path.dirname(snapshotPath), { recursive: true })
    await writeFile(snapshotPath, JSON.stringify({
      source: 'codex', sourceId: 'orphan-1', workspacePath: source, title: '孤立快照', model: 'test',
      createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
      messages: [{ id: 'm1', role: 'user', text: '不要丢失', createdAt: new Date().toISOString(), tools: [] }],
    }))
    const data = {
      workspaces: [], conversations: [] as Conversation[],
      codexImport: { importedAt: new Date().toISOString(), conversations: 0, fullConversations: 0, metadataOnlyConversations: 0, workspaces: 0, automations: 0, memories: 0, skills: 0, mcpServers: 0, plugins: 0, unavailableWorkspaces: 0 },
      restrictWorkspaces: false, deletedConversationIds: [] as string[],
    }
    expect(await recoverCodexImportMetadata(data)).toBe(true)
    expect(data.conversations[0].id).toBe('codex:orphan-1')
    expect(data.conversations[0].messages[0].text).toBe('不要丢失')
    await expect(readFile(path.join(data.workspaces[0].path, '.astra', 'codex-skills-import.json'), 'utf8')).rejects.toThrow()
    expect(await recoverCodexImportMetadata(data)).toBe(false)
  })

  it('rebinds a removed legacy copy to its local source and keeps the continued history', async () => {
    const source = path.join(root, 'old-project')
    await mkdir(source, { recursive: true })
    await writeFile(path.join(source, 'file.txt'), 'old project\n')
    const resolvedSource = await realpath(source)
    const now = new Date().toISOString()
    const data = {
      workspaces: [{ id: 'old', path: path.join(state.userData, 'workspaces/codex/old/project'), name: 'old-project', codexSourcePath: source }],
      conversations: [{
        id: 'codex:old', workspaceId: 'old', title: 'Old', model: 'test', messages: [],
        createdAt: now, updatedAt: now, source: 'codex' as const,
        runtimeId: 'old-runtime', contextSeeded: true,
      }],
      codexImport: null,
      restrictWorkspaces: false,
      deletedConversationIds: [] as string[],
    }

    expect(await migrateCodexWorkspacePaths(data)).toBe(true)
    expect(data.workspaces[0]).toMatchObject({ id: 'old', path: resolvedSource, codexSourcePath: resolvedSource, codexWorkspaceMode: 'local' })
    expect(data.conversations[0].runtimeId).toBeUndefined()
    expect(data.conversations[0].contextSeeded).toBe(false)
    expect(await readFile(path.join(source, 'file.txt'), 'utf8')).toBe('old project\n')
    expect(await migrateCodexWorkspacePaths(data)).toBe(false)
  })
})
