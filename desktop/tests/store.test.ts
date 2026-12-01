import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

const state = vi.hoisted(() => ({ userData: '', home: '' }))
vi.mock('electron', () => ({
  app: {
    getPath: (name: string) => name === 'userData' ? state.userData : name === 'home' ? state.home : '/tmp',
  },
}))

import { DesktopStore } from '../src/main/store'

describe('DesktopStore conversation metadata', () => {
  let root = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-store-test-'))
    state.userData = root
    state.home = path.join(root, 'home')
    await mkdir(state.home, { recursive: true })
  })

  afterEach(async () => {
    await rm(root, { recursive: true, force: true })
  })

  it.each(['{"workspaces":', '{"workspaces":[]}'])('preserves an invalid workspace index', async (contents) => {
    const file = path.join(root, 'workspace.json')
    await writeFile(file, contents)
    const store = new DesktopStore()

    await expect(store.load()).rejects.toThrow(/工作区索引.*原文件已保留/)
    await expect(store.save()).rejects.toThrow(/工作区索引.*原文件已保留/)
    expect(await readFile(file, 'utf8')).toBe(contents)
    await expect(readFile(`${file}.tmp`)).rejects.toMatchObject({ code: 'ENOENT' })
  })

  it('surfaces a read failure without replacing the workspace index', async () => {
    const file = path.join(root, 'workspace.json')
    await mkdir(file)
    const store = new DesktopStore()

    await expect(store.save()).rejects.toThrow(/无法读取工作区索引/)
    await expect(readFile(file)).rejects.toMatchObject({ code: 'EISDIR' })
  })

  it('keeps subsequent saves in order after a temporary write failure', async () => {
    const file = path.join(root, 'workspace.json')
    const store = new DesktopStore()
    const data = await store.load()
    await store.save()
    const original = await readFile(file, 'utf8')
    await mkdir(`${file}.tmp`)
    data.settings.model = 'failed-write'
    await expect(store.save()).rejects.toMatchObject({ code: 'EISDIR' })
    expect(await readFile(file, 'utf8')).toBe(original)

    await rm(`${file}.tmp`, { recursive: true })
    data.settings.model = 'first-retry'
    const first = store.save()
    await Promise.resolve()
    data.settings.model = 'last-retry'
    await Promise.all([first, store.save()])
    expect(JSON.parse(await readFile(file, 'utf8')).settings.model).toBe('last-retry')
  })

  it('defaults missing deletion tombstones to an empty list', async () => {
    await writeFile(path.join(root, 'workspace.json'), JSON.stringify({
      workspaces: [{ id: 'workspace', path: root, name: 'test' }],
      conversations: [],
      codexImport: null,
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: null },
      restrictWorkspaces: false,
    }))
    const store = new DesktopStore()
    expect((await store.load()).deletedConversationIds).toEqual([])
    expect((await store.load()).scheduledTasks).toEqual([])
    expect((await store.load()).scheduledRuns).toEqual([])
    expect((await store.load()).fileAccessGuideCompleted).toBe(true)
    expect((await store.load()).settings.themePreset).toBe('terracotta')
    expect((await store.load()).settings.themeMode).toBe('light')
    expect((await store.load()).settings.notificationsEnabled).toBe(true)
    expect((await store.load()).settings.notificationDoNotDisturb).toBe(false)
  })

  it('defaults the legacy restriction flag while preserving machine-specific workspaces', async () => {
    const allowed = path.join(root, 'sample-app')
    const other = path.join(root, 'other-project')
    await writeFile(path.join(root, 'workspace.json'), JSON.stringify({
      workspaces: [
        { id: 'allowed', path: allowed, name: 'sample-app' },
        { id: 'other', path: other, name: 'other-project' },
      ],
      conversations: [
        { id: 'allowed-chat', workspaceId: 'allowed', title: 'Allowed', model: 'test', messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString() },
        { id: 'other-chat', workspaceId: 'other', title: 'Other', model: 'test', messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString() },
      ],
      codexImport: null,
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'other', activeConversationId: 'other-chat' },
    }))
    const store = new DesktopStore()
    const data = await store.load()
    expect(data.restrictWorkspaces).toBe(true)
    expect(data.workspaces.map((workspace) => workspace.id)).toEqual(['allowed', 'other'])
    expect(data.conversations.map((conversation) => conversation.id)).toEqual(['allowed-chat', 'other-chat'])
    expect(data.settings.activeWorkspaceId).toBe('other')
  })

  it('re-enables the workspace policy for legacy Codex imports even when the flag was false', async () => {
    const allowed = path.join(root, 'sample-app')
    const other = path.join(root, 'test1127')
    await writeFile(path.join(root, 'workspace.json'), JSON.stringify({
      workspaces: [
        { id: 'allowed', path: allowed, name: 'sample-app' },
        { id: 'other', path: other, name: 'test1127', managed: true, codexSourcePath: other },
      ],
      conversations: [],
      codexImport: { importedAt: new Date().toISOString(), conversations: 1, fullConversations: 1, metadataOnlyConversations: 0, workspaces: 2, automations: 0, memories: 0, skills: 0, mcpServers: 0, plugins: 0, unavailableWorkspaces: 0 },
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'other', activeConversationId: null },
      restrictWorkspaces: false,
    }))
    const store = new DesktopStore()
    const data = await store.load()
    expect(data.restrictWorkspaces).toBe(true)
    expect(data.workspaces.map((workspace) => workspace.id)).toEqual(['allowed'])
  })

  it('remaps related records when duplicate workspaces are merged', async () => {
    const source = path.join(root, 'Sample Project')
    const copy = path.join(root, 'workspaces', 'codex', 'copy')
    const now = new Date().toISOString()
    await writeFile(path.join(root, 'workspace.json'), JSON.stringify({
      workspaces: [
        { id: 'native', path: source, name: 'Sample Project' },
        { id: 'copy', path: copy, name: 'Sample Project（Codex 快照）', managed: true, codexSourcePath: source },
      ],
      conversations: [
        { id: 'native-chat', workspaceId: 'native', title: 'Native', model: 'test', messages: [], createdAt: now, updatedAt: now },
        { id: 'codex-chat', workspaceId: 'copy', title: 'Codex', model: 'test', messages: [], createdAt: now, updatedAt: now, source: 'codex' },
      ],
      subagents: [{ id: 'subagent', workspaceId: 'native', title: 'Subagent', model: 'test', messages: [], createdAt: now, updatedAt: now, sideTask: true }],
      collaborationTasks: [{ id: 'collaboration', originConversationId: 'native-chat', targetConversationId: 'codex-chat', workspaceId: 'native', instruction: 'test', status: 'completed', depth: 0, createdAt: now, updatedAt: now }],
      works: [{ id: 'work', workspaceId: 'native', goal: 'test', doneWhen: [], status: 'ready_for_review', tasks: [], artifacts: [], createdAt: now, updatedAt: now }],
      scheduledTasks: [{ id: 'task', workspaceId: 'native', name: 'test', prompt: 'test', model: 'test', permissionMode: 'prompt', schedule: { kind: 'daily', time: '09:00' }, enabled: true, nextRunAt: now, createdAt: now, updatedAt: now }],
      scheduledRuns: [{ id: 'run', taskId: 'task', workspaceId: 'native', model: 'test', permissionMode: 'prompt', trigger: 'manual', status: 'completed', createdAt: now, finishedAt: now }],
      codexImport: { importedAt: now, conversations: 1, fullConversations: 1, metadataOnlyConversations: 0, workspaces: 1, automations: 0, memories: 0, skills: 0, mcpServers: 0, plugins: 0, unavailableWorkspaces: 0 },
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'native', activeConversationId: 'native-chat' },
      restrictWorkspaces: false,
    }))
    const store = new DesktopStore()
    const data = await store.load()
    expect(data.workspaces.map((workspace) => workspace.id)).toEqual(['copy'])
    expect(data.conversations.every((conversation) => conversation.workspaceId === 'copy')).toBe(true)
    expect(data.subagents[0].workspaceId).toBe('copy')
    expect(data.collaborationTasks[0].workspaceId).toBe('copy')
    expect(data.works[0].workspaceId).toBe('copy')
    expect(data.scheduledTasks[0].workspaceId).toBe('copy')
    expect(data.scheduledRuns[0].workspaceId).toBe('copy')
  })

  it('keeps dynamically discovered workspaces when the legacy policy is enabled', async () => {
    const allowed = path.join(root, 'sample-app')
    const other = path.join(root, 'other-project')
    await writeFile(path.join(root, 'workspace.json'), JSON.stringify({
      workspaces: [
        { id: 'allowed', path: allowed, name: 'sample-app' },
        { id: 'other', path: other, name: 'other-project' },
      ],
      conversations: [
        { id: 'other-chat', workspaceId: 'other', title: 'Other', model: 'test', messages: [], createdAt: new Date().toISOString(), updatedAt: new Date().toISOString() },
      ],
      codexImport: null,
      settings: { model: 'test', permissionMode: 'prompt', activeWorkspaceId: 'other', activeConversationId: 'other-chat' },
      restrictWorkspaces: true,
    }))
    const store = new DesktopStore()
    const data = await store.load()
    expect(data.restrictWorkspaces).toBe(true)
    expect(data.workspaces.map((workspace) => workspace.id)).toEqual(['allowed', 'other'])
    expect(data.conversations.map((conversation) => conversation.id)).toEqual(['other-chat'])
    expect(data.settings.activeWorkspaceId).toBe('other')
  })

  it('persists appearance preferences across restarts', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    data.settings.themePreset = 'ocean'
    data.settings.themeMode = 'dark'
    await store.save()

    const reloaded = new DesktopStore()
    expect((await reloaded.load()).settings.themePreset).toBe('ocean')
    expect((await reloaded.load()).settings.themeMode).toBe('dark')
  })

  it('persists notification preferences across restarts', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    data.settings.notificationsEnabled = false
    data.settings.notificationDoNotDisturb = true
    await store.save()

    const reloaded = new DesktopStore()
    expect((await reloaded.load()).settings.notificationsEnabled).toBe(false)
    expect((await reloaded.load()).settings.notificationDoNotDisturb).toBe(true)
  })

  it('starts fresh installs outside Documents and shows the file access guide', async () => {
    await mkdir(path.join(state.home, 'Documents', 'ChatGPT', 'Sample Project'), { recursive: true })
    const store = new DesktopStore()
    const data = await store.load()
    expect(data.workspaces[0].path).toBe(state.home)
    expect(data.fileAccessGuideCompleted).toBe(false)
    await store.save()
    const persisted = JSON.parse(await readFile(path.join(root, 'workspace.json'), 'utf8'))
    expect(persisted.fileAccessGuideCompleted).toBe(false)
  })

  it('keeps a completed file access authorization dismissed across restarts', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    data.fileAccessGuideCompleted = true
    await store.save()

    const reloaded = new DesktopStore()
    expect((await reloaded.load()).fileAccessGuideCompleted).toBe(true)
  })

  it('preserves queued messages and migrates legacy permission modes', async () => {
    await writeFile(path.join(root, 'workspace.json'), JSON.stringify({
      workspaces: [{ id: 'workspace', path: root, name: 'test' }],
      conversations: [{
        id: 'conversation', workspaceId: 'workspace', title: 'test', model: 'test',
        messages: [
          { id: 'queued', role: 'user', text: 'Follow up', createdAt: new Date().toISOString(), status: 'queued', tools: [] },
          { id: 'assistant', role: 'assistant', text: '', createdAt: new Date().toISOString(), status: 'streaming', tools: [] },
        ],
        createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), source: 'astra',
        checkpoints: [{
          id: 'checkpoint', conversationId: 'conversation', messageId: 'assistant', kind: 'turn_started',
          label: '开始', status: 'running', createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), messageCount: 2,
        }],
      }],
      codexImport: null,
      settings: { model: 'test', permissionMode: 'accept_edits', activeWorkspaceId: 'workspace', activeConversationId: 'conversation' },
      restrictWorkspaces: false,
    }))
    const store = new DesktopStore()
    const data = await store.load()
    expect(data.settings.permissionMode).toBe('auto')
    expect(data.conversations[0].messages[0].status).toBe('queued')
    expect(data.conversations[0].messages[1].status).toBe('interrupted')
    expect(data.conversations[0].checkpoints?.[0].status).toBe('interrupted')
  })

  it('persists subagent metadata while keeping transcripts external', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    data.subagents = [{
      id: 'subagent', workspaceId: data.workspaces[0].id, title: 'Research', model: 'test',
      messages: [{ id: 'message', role: 'assistant', text: ' Findings ', createdAt: new Date().toISOString(), status: 'completed', tools: [] }],
      createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), source: 'astra', sideTask: true, parentId: 'parent',
      subagent: { name: 'Research', description: 'Research task', status: 'completed', stepId: 'step' },
    }]
    await store.save()
    const persisted = JSON.parse(await readFile(path.join(root, 'workspace.json'), 'utf8'))
    expect(persisted.subagents[0].subagent.status).toBe('completed')
    expect(persisted.subagents[0].messages).toEqual([])
  })

  it('persists durable Work records across restarts', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    data.works = [{
      id: 'work-1',
      workspaceId: data.workspaces[0].id,
      goal: '完成发布',
      doneWhen: ['测试通过'],
      status: 'ready_for_review',
      activity: 'idle',
      deliveryStatus: 'ready_for_review',
      branchId: 'release-1',
      totalCriteria: 1,
      satisfiedCriteria: 1,
      tasks: [{ id: 'task-1', title: '构建', status: 'completed' }],
      artifacts: [],
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    }]
    await store.save()
    const reloaded = new DesktopStore()
    expect((await reloaded.load()).works[0]).toMatchObject({ id: 'work-1', goal: '完成发布', status: 'ready_for_review' })
  })

  it('persists scheduled tasks and run history across restarts', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    const now = new Date().toISOString()
    data.scheduledTasks = [{
      id: 'task-1',
      name: '每日检查',
      prompt: '检查项目并生成日报',
      workspaceId: data.workspaces[0].id,
      model: 'test',
      permissionMode: 'plan',
      schedule: { kind: 'daily', time: '09:00' },
      enabled: true,
      nextRunAt: now,
      createdAt: now,
      updatedAt: now,
    }]
    data.scheduledRuns = [{
      id: 'run-1',
      taskId: 'task-1',
      workspaceId: data.workspaces[0].id,
      model: 'test',
      permissionMode: 'plan',
      trigger: 'manual',
      status: 'completed',
      createdAt: now,
      finishedAt: now,
      summary: '检查完成',
    }]
    await store.save()
    const reloaded = new DesktopStore()
    expect((await reloaded.load()).scheduledTasks[0]).toMatchObject({ id: 'task-1', name: '每日检查' })
    expect((await reloaded.load()).scheduledRuns[0]).toMatchObject({ id: 'run-1', status: 'completed' })
  })

  it('persists tombstones while keeping message snapshots external', async () => {
    const store = new DesktopStore()
    const data = await store.load()
    data.deletedConversationIds = ['codex:deleted']
    data.conversations = [{
      id: 'native', workspaceId: data.workspaces[0].id, title: 'test', model: 'test',
      messages: [{ id: 'message', role: 'user', text: 'secret', createdAt: new Date().toISOString(), tools: [] }],
      createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), source: 'astra', pinnedGlobal: true,
    }]
    await store.save()
    const persisted = JSON.parse(await readFile(path.join(root, 'workspace.json'), 'utf8'))
    expect(persisted.deletedConversationIds).toEqual(['codex:deleted'])
    expect(persisted.conversations[0].pinnedGlobal).toBe(true)
    expect(persisted.conversations[0].messages).toEqual([])
  })
})
