import type { CapabilityAuditEvent, CapabilityCallLog, CapabilityCenterSnapshot, Conversation, McpServerInfo, SkillInfo } from '@shared/types'
import { cliError, runCli } from './cli'
import { readMcpServers } from './mcp'
import { readImportedResourceInventory } from './imported-resources'

interface RawSkillList {
  skills?: Array<{
    skill_id?: unknown
    skill_name?: unknown
    version?: unknown
    source?: unknown
    status?: unknown
    description?: unknown
  }>
  total?: unknown
  next_cursor?: unknown
}

export async function readSkills(executable: string, workspacePath: string): Promise<SkillInfo[]> {
  const skills: SkillInfo[] = []
  const limit = 100
  for (let offset = 0; offset < 10_000; offset += limit) {
    const { stdout } = await runCli(executable, ['skill', 'list', '--limit', String(limit), '--offset', String(offset)], workspacePath, 20_000)
    const parsed = JSON.parse(stdout) as RawSkillList
    const page = (parsed.skills || []).flatMap((skill) => {
      const id = value(skill.skill_id) || value(skill.skill_name)
      const name = value(skill.skill_name) || id
      if (!id || !name) return []
      return [{
        id,
        name,
        version: value(skill.version) || '未知版本',
        source: value(skill.source) || 'unknown',
        status: value(skill.status) || 'unknown',
        description: value(skill.description) || '',
      }]
    })
    skills.push(...page)
    const total = typeof parsed.total === 'number' ? parsed.total : 0
    if (page.length < limit || (total > 0 && skills.length >= total) || parsed.next_cursor === null) break
  }
  return skills
}

export async function readMcpServersForCapability(workspacePath: string): Promise<McpServerInfo[]> {
  return readMcpServers(workspacePath)
}

export function parsePermissionTrace(raw: string): CapabilityAuditEvent[] {
  const lines = raw.split('\n').map((line) => line.trim()).filter(Boolean)
  if (lines.length === 0) return []
  const events = lines.flatMap((line, index) => {
    const record = parseObject(line)
    const detail = record ? normalizeTraceSummary(record) : line
    if (!detail) return []
    return [{
      id: typeof record?.id === 'string' ? record.id : `permission-${index}`,
      createdAt: traceDate(record) || new Date().toISOString(),
      summary: detail,
    }]
  })
  return events.sort((a, b) => b.createdAt.localeCompare(a.createdAt))
}

export async function readPermissionTrace(executable: string, workspacePath: string): Promise<CapabilityAuditEvent[]> {
  const { stdout } = await runCli(executable, ['permissions', 'trace'], workspacePath, 20_000)
  return parsePermissionTrace(stdout)
}

export function buildCapabilityCallLogs(conversations: Conversation[]): CapabilityCallLog[] {
  const logs: CapabilityCallLog[] = []
  for (const conversation of conversations) {
    for (const message of conversation.messages) {
      for (const step of message.steps || []) {
        if (step.kind === 'message' || step.kind === 'thinking') continue
        const failed = step.status === 'failed'
        logs.push({
          id: step.id,
          source: sourceForTool(step.toolName, step.kind),
          tool: step.toolName || step.title,
          conversationId: conversation.id,
          conversationTitle: conversation.title,
          status: step.status,
          startedAt: step.startedAt,
          completedAt: step.completedAt,
          durationMs: step.durationMs,
          failureReason: failed ? failureReason(conversation, message.id, step) : undefined,
        })
      }
      for (const tool of message.tools) {
        if (message.steps?.some((step) => step.toolName === tool.name)) continue
        logs.push({
          id: tool.id,
          source: sourceForTool(tool.name, 'tool'),
          tool: tool.name || '未知工具',
          conversationId: conversation.id,
          conversationTitle: conversation.title,
          status: tool.status,
          startedAt: message.createdAt,
          failureReason: tool.status === 'failed' ? failureReason(conversation, message.id, { startedAt: message.createdAt, detail: tool.description }) : undefined,
        })
      }
    }
  }
  return logs.sort((a, b) => b.startedAt.localeCompare(a.startedAt)).slice(0, 300)
}

export async function readCapabilityCenter(
  executable: string,
  workspacePath: string,
  conversations: Conversation[],
  operationLogs: CapabilityOperationLog[],
  snapshotRoot: string,
): Promise<Omit<CapabilityCenterSnapshot, 'collaborationService'>> {
  const [mcp, skills, audit, resources] = await Promise.allSettled([
    readMcpServersForCapability(workspacePath),
    readSkills(executable, workspacePath),
    readPermissionTrace(executable, workspacePath),
    readImportedResourceInventory(snapshotRoot),
  ])
  const inventory = settled(resources, { plugins: [], automations: [] })
  return {
    loadedAt: new Date().toISOString(),
    mcpServers: settled(mcp, []),
    skills: settled(skills, []),
    importedPlugins: inventory.plugins,
    importedAutomations: inventory.automations,
    resourceActivation: inventory.activation,
    callLogs: buildCapabilityCallLogs(conversations),
    operationLogs,
    permissionAudit: settled(audit, []),
    mcpError: rejected(mcp),
    skillError: rejected(skills),
    auditError: rejected(audit),
    resourceError: rejected(resources),
  }
}

type CapabilityOperationLog = CapabilityCenterSnapshot['operationLogs'][number]

function value(input: unknown): string {
  return typeof input === 'string' && input.trim() ? input.trim() : ''
}

function parseObject(raw: string): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(raw) as unknown
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed as Record<string, unknown> : null
  } catch {
    return null
  }
}

function normalizeTraceSummary(record: Record<string, unknown>): string {
  const preferred = ['event', 'action', 'summary', 'message', 'tool', 'reason']
  for (const key of preferred) {
    const value = record[key]
    if (typeof value === 'string' && value.trim()) return value.trim()
  }
  return Object.entries(record)
    .filter(([, value]) => typeof value === 'string')
    .slice(0, 3)
    .map(([key, value]) => `${key}: ${String(value)}`)
    .join(' · ')
}

function traceDate(record: Record<string, unknown> | null): string | undefined {
  if (!record) return undefined
  for (const key of ['created_at', 'createdAt', 'timestamp']) {
    const value = record[key]
    if (typeof value === 'string') return value
  }
  return undefined
}

function sourceForTool(toolName: string | undefined, kind: string): string {
  const name = toolName || ''
  const [prefix, server] = name.split('__')
  if (prefix?.toLowerCase() === 'mcp' && server) return `MCP · ${server}`
  if (kind === 'command') return 'Shell'
  if (kind === 'edit') return '文件编辑'
  if (kind === 'read') return '文件读取'
  if (kind === 'search') return '搜索'
  if (kind === 'web') return '网页'
  if (kind === 'subagent') return '子智能体'
  return '内置工具'
}

function failureReason(
  conversation: Conversation,
  messageId: string,
  step: { startedAt: string; detail?: string },
): string {
  const systemError = conversation.messages.find((message) => (
    message.role === 'system' &&
    (message.status === 'failed' || message.status === 'interrupted') &&
    message.createdAt >= step.startedAt &&
    message.id !== messageId
  ))
  return (systemError?.text || step.detail || '失败原因未由运行时返回。').slice(0, 500)
}

function settled<T>(result: PromiseSettledResult<T>, fallback: T): T {
  return result.status === 'fulfilled' ? result.value : fallback
}

function rejected(result: PromiseSettledResult<unknown>): string | undefined {
  return result.status === 'rejected' ? cliError(result.reason).message : undefined
}
