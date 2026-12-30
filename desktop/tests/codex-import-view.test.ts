import { describe, expect, it } from 'vitest'
import type { CodexDetection, CodexImportProgress } from '@shared/types'
import {
  codexImportItems,
  codexImportPercent,
  codexImportRemainingMs,
  codexSelectionLabel,
  formatCodexImportRemaining,
} from '../src/renderer/codex-import-view'

const detection: CodexDetection = {
  available: true,
  conversations: 60,
  allowedConversations: 50,
  fullConversations: 45,
  metadataOnlyConversations: 15,
  workspaces: 55,
  allowedWorkspaces: 49,
  automations: 2,
  memories: 3,
  skills: 4,
  mcpServers: 5,
  plugins: 6,
  unavailableWorkspaces: 0,
  workspaceItems: [
    { path: '/selected', name: 'Selected', conversations: 3, available: true },
    { path: '/other', name: 'Other', conversations: 7, available: true },
  ],
}

function progress(patch: Partial<CodexImportProgress>): CodexImportProgress {
  return { phase: 'conversations', current: 0, total: 10, startedAt: '2026-12-01T00:00:00.000Z', ...patch }
}

describe('Codex import view', () => {
  it('distinguishes the current selection from the detected workspace total', () => {
    const selection = {
      includeConversations: true,
      includeWorkspaces: true,
      selectedWorkspaces: ['/selected'],
      resources: { automations: true, memories: true, skills: true, mcpServers: true, plugins: true },
    }
    const items = codexImportItems(detection, selection)
    expect(codexSelectionLabel(detection, selection)).toBe('本次已选 1 个工作区')
    expect(items.find(([label]) => label === '工作区')?.[1]).toBe('本次已选 1 个 · 可导入共 49 个')
    expect(items.find(([label]) => label === '对话')?.[1]).toBe('本次导入 3 条 · 来自 1 个工作区')
  })

  it('shows excluded conversations and resources as not selected', () => {
    const selection = {
      includeConversations: false,
      includeWorkspaces: false,
      selectedWorkspaces: [],
      resources: { automations: false, memories: true, skills: false, mcpServers: false, plugins: true },
    }
    const items = codexImportItems(detection, selection)
    expect(codexSelectionLabel(detection, selection)).toBe('仅导入所选资源')
    expect(items.find(([label]) => label === '对话')?.[1]).toBe('本次不导入')
    expect(items.find(([label]) => label === '工作区')?.[1]).toBe('本次不导入')
    expect(items.find(([label]) => label === '定时任务')?.[1]).toBe('本次不导入')
    expect(items.find(([label]) => label === '记忆')?.[1]).toBe('本次导入 3 条记忆')
  })

  it('uses indeterminate progress until the total is known and reserves completion for completion', () => {
    expect(codexImportPercent(progress({ phase: 'preparing', total: undefined }))).toBeUndefined()
    expect(codexImportPercent(progress({ current: 5 }))).toBe(50)
    expect(codexImportPercent(progress({ phase: 'saving', current: 10 }))).toBe(99)
    expect(codexImportPercent(progress({ phase: 'completed', current: 10 }))).toBe(100)
  })

  it('estimates remaining time from observed throughput only after work has completed', () => {
    const startedAt = '2026-12-01T00:00:00.000Z'
    const now = Date.parse('2026-12-01T00:00:10.000Z')
    expect(codexImportRemainingMs(progress({ startedAt, current: 0 }), now)).toBeUndefined()
    expect(codexImportRemainingMs(progress({ startedAt, current: 2 }), now)).toBe(40_000)
    expect(codexImportRemainingMs(progress({ startedAt, current: 10 }), now)).toBeUndefined()
    expect(codexImportRemainingMs(progress({ startedAt: 'invalid', current: 2 }), now)).toBeUndefined()
    expect(formatCodexImportRemaining(40_000)).toBe('40 秒')
    expect(formatCodexImportRemaining(61_000)).toBe('2 分钟')
    expect(formatCodexImportRemaining(3_900_000)).toBe('1 小时 5 分钟')
  })
})
