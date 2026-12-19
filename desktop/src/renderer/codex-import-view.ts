import type { CodexDetection, CodexImportProgress } from '@shared/types'
import type { CodexImportSelection } from './CodexImportSelectionModal'

type ResourceKey = 'automations' | 'memories' | 'skills' | 'mcpServers' | 'plugins'

export function selectedCodexWorkspaces(detection: CodexDetection, selection: CodexImportSelection) {
  const selectedPaths = selection.selectedWorkspaces
    ? new Set(selection.selectedWorkspaces)
    : new Set(detection.workspaceItems.map((workspace) => workspace.path))
  return detection.workspaceItems.filter((workspace) => selectedPaths.has(workspace.path))
}

export function codexImportItems(detection: CodexDetection, selection: CodexImportSelection | null) {
  const resources: Array<{ key: ResourceKey; label: string; count: number }> = [
    { key: 'automations', label: '定时任务', count: detection.automations },
    { key: 'memories', label: '记忆', count: detection.memories },
    { key: 'skills', label: 'Skill', count: detection.skills },
    { key: 'mcpServers', label: 'MCP 连接器', count: detection.mcpServers },
    { key: 'plugins', label: '插件', count: detection.plugins },
  ]
  if (!selection) {
    return [
      ['对话', `${detection.allowedConversations} 条可导入 · 源数据 ${detection.conversations} 条`],
      ['工作区', `${detection.allowedWorkspaces} 个可导入 · 源数据 ${detection.workspaces} 个`],
      ['定时任务', `${detection.automations} 个任务定义 · 保留提示词与计划`],
      ['记忆', `${detection.memories} 条记忆`],
      ['Skill', `${detection.skills} 个 Skill · 导入后自动注册`],
      ['MCP 连接器', `${detection.mcpServers} 个连接器 · 无凭据自动启用`],
      ['插件', `${detection.plugins} 个插件 · 按兼容性展示`],
    ] as const
  }

  const hasWorkspaces = selection.includeConversations !== false || selection.includeWorkspaces !== false
  const workspaces = hasWorkspaces ? selectedCodexWorkspaces(detection, selection) : []
  const conversations = selection.includeConversations !== false
    ? workspaces.reduce((total, workspace) => total + workspace.conversations, 0)
    : 0
  const resourceDetails = resources.map(({ key, label, count }) => {
    const selected = selection.resources?.[key] !== false
    const suffix = key === 'automations' ? '个任务定义'
      : key === 'memories' ? '条记忆'
        : key === 'skills' ? '个 Skill'
          : key === 'mcpServers' ? '个连接器' : '个插件'
    return [label, selected ? `本次导入 ${count} ${suffix}` : '本次不导入'] as const
  })
  return [
    ['对话', selection.includeConversations !== false ? `本次导入 ${conversations} 条 · 来自 ${workspaces.length} 个工作区` : '本次不导入'],
    ['工作区', hasWorkspaces ? `本次已选 ${workspaces.length} 个 · 可导入共 ${detection.allowedWorkspaces} 个` : '本次不导入'],
    ...resourceDetails,
  ] as const
}

export function codexSelectionLabel(detection: CodexDetection, selection: CodexImportSelection | null): string {
  if (!selection) return '全部内容'
  const hasWorkspaces = selection.includeConversations !== false || selection.includeWorkspaces !== false
  if (!hasWorkspaces) return '仅导入所选资源'
  return `本次已选 ${selectedCodexWorkspaces(detection, selection).length} 个工作区`
}

export function codexImportPercent(progress: CodexImportProgress): number | undefined {
  if (progress.phase === 'completed') return 100
  if (!progress.total || progress.total <= 0) return undefined
  return Math.min(99, Math.max(0, Math.round(progress.current / progress.total * 100)))
}

export function codexImportRemainingMs(progress: CodexImportProgress, now: number): number | undefined {
  if (progress.phase === 'completed' || !progress.total || progress.current <= 0 || progress.current >= progress.total) return undefined
  const startedAt = Date.parse(progress.startedAt)
  if (!Number.isFinite(startedAt)) return undefined
  const elapsed = Math.max(0, now - startedAt)
  return elapsed / progress.current * (progress.total - progress.current)
}

export function formatCodexImportRemaining(durationMs: number): string {
  const seconds = Math.max(1, Math.ceil(durationMs / 1000))
  if (seconds < 60) return `${seconds} 秒`
  const minutes = Math.ceil(seconds / 60)
  if (minutes < 60) return `${minutes} 分钟`
  const hours = Math.floor(minutes / 60)
  const remainingMinutes = minutes % 60
  return remainingMinutes ? `${hours} 小时 ${remainingMinutes} 分钟` : `${hours} 小时`
}
