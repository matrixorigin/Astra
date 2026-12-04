import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import type { WorkActivity, WorkRecord, WorkStartInput, WorkStatus, WorkTask, WorkTaskStatus } from '@shared/types'
import { cliError, runCli } from './cli'

type JsonObject = Record<string, unknown>

export interface WorkObservationContext {
  id: string
  workspaceId: string
  goal?: string
  doneWhen?: string[]
  activity?: WorkActivity
  existing?: WorkRecord
}

export interface WorkLaunchResult {
  record: WorkRecord
  process: ChildProcessWithoutNullStreams
}

export interface WorkLaunchCallbacks {
  onExit?: (record: WorkRecord, code: number | null, signal: NodeJS.Signals | null) => void
}

function object(value: unknown): JsonObject {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as JsonObject : {}
}

function text(value: unknown): string {
  return typeof value === 'string' ? value.trim() : ''
}

function number(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined
}

function firstText(source: JsonObject, keys: string[]): string {
  for (const key of keys) {
    const value = text(source[key])
    if (value) return value
  }
  return ''
}

function arrayValue(value: unknown): unknown[] {
  return Array.isArray(value) ? value : []
}

export function parseJsonOutput(stdout: string): unknown {
  const trimmed = stdout.trim()
  if (!trimmed) return null
  try {
    return JSON.parse(trimmed) as unknown
  } catch {
    for (const line of trimmed.split('\n').reverse()) {
      try {
        return JSON.parse(line.trim()) as unknown
      } catch {
        continue
      }
    }
    const start = trimmed.indexOf('{')
    const end = trimmed.lastIndexOf('}')
    if (start >= 0 && end > start) {
      try {
        return JSON.parse(trimmed.slice(start, end + 1)) as unknown
      } catch {
        return null
      }
    }
    return null
  }
}

export function parseWorkStartLine(line: string): { workId: string; branchId: string } | null {
  const match = line.trim().match(/^Work\s+([A-Za-z0-9][A-Za-z0-9._:-]*)\s+·\s+branch\s+([A-Za-z0-9][A-Za-z0-9._:/-]*)$/)
  return match ? { workId: match[1], branchId: match[2] } : null
}

export function extractWorkId(value: unknown, stdout = ''): string {
  const visit = (candidate: unknown, depth: number): string => {
    if (depth > 5 || !candidate || typeof candidate !== 'object') return ''
    if (Array.isArray(candidate)) {
      for (const item of candidate.slice(0, 20)) {
        const found = visit(item, depth + 1)
        if (found) return found
      }
      return ''
    }
    const source = object(candidate)
    for (const key of ['workId', 'work_id', 'workID']) {
      const id = text(source[key])
      if (id) return id
    }
    for (const key of ['work', 'result', 'data', 'observation', 'overview']) {
      const found = visit(source[key], depth + 1)
      if (found) return found
    }
    return ''
  }
  const fromJson = visit(value, 0)
  if (fromJson) return fromJson
  const match = stdout.match(/\bwork(?:[_ -]?id)?\s*[:=]\s*([A-Za-z0-9][A-Za-z0-9._:-]*)/i)
  return match?.[1] || ''
}

const workStatuses = new Set<WorkStatus>(['running', 'waiting', 'paused', 'blocked', 'ready_for_review', 'completed', 'failed', 'unknown'])

function statusFromDelivery(deliveryStatus: string): WorkStatus {
  if (deliveryStatus === 'verification_required' || deliveryStatus === 'branch_basis_out_of_date' || deliveryStatus === 'subject_unavailable') return 'blocked'
  if (deliveryStatus.includes('fail') || deliveryStatus.includes('error')) return 'failed'
  return workStatuses.has(deliveryStatus as WorkStatus) ? deliveryStatus as WorkStatus : 'unknown'
}

function normalizeTaskStatus(executionValue: unknown, deliveryValue?: unknown): WorkTaskStatus {
  const delivery = text(deliveryValue).toLowerCase()
  if (delivery.includes('fail') || delivery.includes('error')) return 'failed'
  if (delivery.includes('block')) return 'blocked'
  const status = text(executionValue).toLowerCase()
  if (!status || status === 'not_started') return 'pending'
  if (status.includes('run') || status.includes('active') || status.includes('progress')) return 'running'
  if (status.includes('pause') || status.includes('suspend')) return 'paused'
  if (status.includes('complete') || status.includes('success') || status === 'done' || status === 'delivered' || status === 'delegated') return 'completed'
  if (status.includes('fail') || status.includes('error')) return 'failed'
  if (status.includes('cancel')) return 'cancelled'
  if (status.includes('block') || status.includes('wait') || status.includes('review')) return 'blocked'
  return 'unknown'
}

function normalizeDoneWhen(value: unknown): string[] {
  return arrayValue(value).flatMap((item) => {
    if (typeof item === 'string') return item.trim() ? [item.trim()] : []
    const source = object(item)
    const criterion = firstText(source, ['criterion', 'statement', 'description', 'text', 'goal', 'name'])
    return criterion ? [criterion] : []
  })
}

function normalizeTasks(graphValue: unknown): WorkTask[] {
  const graph = object(graphValue)
  const entries = arrayValue(object(graph.items).entries || graph.entries)
  const dependencyGraph = object(graph.dependencies)
  const dependencyEntries = arrayValue(dependencyGraph.entries)
  const dependencies = new Map<string, string[]>()
  for (const edgeValue of dependencyEntries) {
    const edge = object(edgeValue)
    const from = firstText(edge, ['predecessor_item_id', 'from', 'source', 'parent'])
    const to = firstText(edge, ['successor_item_id', 'to', 'target', 'child'])
    if (from && to) dependencies.set(to, [...(dependencies.get(to) || []), from])
  }
  return entries.slice(0, 200).map((item, index) => {
    const task = object(item)
    const execution = object(task.execution)
    const delivery = object(task.delivery)
    const verification = object(task.verification)
    const id = firstText(task, ['item_id', 'task_id', 'id', 'key']) || `task-${index + 1}`
    const detail = [
      firstText(task, ['expected_result', 'objective']),
      firstText(delivery, ['summary']),
      verification.status === 'stale_evidence' ? '验证证据已过期' : '',
    ].filter(Boolean).join('\n')
    return {
      id,
      title: firstText(task, ['objective', 'title', 'name', 'label']) || `任务 ${index + 1}`,
      status: normalizeTaskStatus(execution.status || task.status || task.state, delivery.status),
      detail: detail || undefined,
      dependsOn: dependencies.get(id),
    }
  })
}

export function normalizeWorkRecord(value: unknown, context: WorkObservationContext): WorkRecord {
  const source = object(value)
  const report = object(source.work || source.observation || source)
  const overview = object(report.overview || source.overview)
  const goal = object(overview.goal)
  const delivery = object(overview.delivery)
  const branch = object(overview.delivery_branch)
  const finding = object(report.finding)
  const graph = source.task_graph || source.taskGraph || report.task_graph || report.taskGraph
  const now = new Date().toISOString()
  const activity = context.activity || context.existing?.activity || 'unknown'
  const currentDelivery = firstText(delivery, ['status']) || firstText(overview, ['delivery_status'])
  const deliveryStatus = currentDelivery || context.existing?.deliveryStatus || ''
  const cliStatus = firstText(overview, ['status']) || firstText(report, ['status'])
  const status = workStatuses.has(cliStatus as WorkStatus)
    ? cliStatus as WorkStatus
    : currentDelivery ? statusFromDelivery(currentDelivery) : context.existing?.status || 'unknown'
  const branchId = firstText(branch, ['branch_id', 'branchId']) || context.existing?.branchId
  const goalText = firstText(goal, ['goal', 'objective', 'statement'])
    || firstText(overview, ['goal', 'objective'])
    || context.goal
    || context.existing?.goal
    || '未命名目标'
  const doneWhenValue = source.done_when ?? source.doneWhen ?? report.done_when ?? report.doneWhen
  const doneWhen = normalizeDoneWhen(doneWhenValue)
  return {
    id: context.id,
    workspaceId: context.workspaceId,
    goal: goalText,
    doneWhen: doneWhen.length > 0 ? doneWhen : context.existing?.doneWhen || context.doneWhen || [],
    status,
    activity,
    processNote: context.existing?.processNote,
    deliveryStatus: deliveryStatus || undefined,
    summary: firstText(finding, ['cause_code', 'fact_code']) || context.existing?.summary,
    branch: branchId || context.existing?.branch,
    branchId,
    totalCriteria: number(delivery.required_criterion_count) ?? context.existing?.totalCriteria,
    satisfiedCriteria: number(delivery.satisfied_criterion_count) ?? context.existing?.satisfiedCriteria,
    tasks: graph === undefined ? context.existing?.tasks || [] : normalizeTasks(graph),
    artifacts: context.existing?.artifacts || [],
    error: firstText(report, ['error', 'failure_reason']) || firstText(source, ['error', 'failure_reason']),
    createdAt: context.existing?.createdAt || now,
    updatedAt: context.existing?.updatedAt || now,
    lastSyncedAt: now,
  }
}

function launchWorkProcess(
  executable: string,
  workspacePath: string,
  args: string[],
  initial: WorkRecord,
  callbacks: WorkLaunchCallbacks,
): Promise<WorkLaunchResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(executable, args, { cwd: workspacePath, stdio: ['pipe', 'pipe', 'pipe'] })
    let stderr = ''
    let buffer = ''
    let settled = false
    let launchedRecord: WorkRecord | null = null
    let launchTimer: NodeJS.Timeout | null = null
    const fail = (error: Error) => {
      if (settled) return
      settled = true
      if (launchTimer) clearTimeout(launchTimer)
      child.kill()
      reject(error)
    }
    child.stderr.setEncoding('utf8')
    child.stderr.on('data', (chunk: string) => {
      stderr = `${stderr}${chunk}`.slice(-65_536)
      buffer += chunk
      let newline = buffer.indexOf('\n')
      while (newline >= 0) {
        const line = buffer.slice(0, newline).replace(/\r$/, '')
        buffer = buffer.slice(newline + 1)
        const parsed = parseWorkStartLine(line)
        if (parsed && !settled) {
          settled = true
          if (launchTimer) clearTimeout(launchTimer)
          launchedRecord = { ...initial, id: parsed.workId, branchId: parsed.branchId, branch: parsed.branchId }
          resolve({ record: launchedRecord, process: child })
        }
        newline = buffer.indexOf('\n')
      }
    })
    child.stdout.resume()
    child.on('error', (error) => fail(error))
    child.on('exit', (code, signal) => {
      if (!settled) {
        fail(new Error(stderr.trim() || `Astra Work 启动失败（${code ?? signal ?? 'unknown'}）。`))
        return
      }
      if (launchedRecord) callbacks.onExit?.(launchedRecord, code, signal)
    })
    launchTimer = setTimeout(() => fail(new Error('Astra Work 启动超时，未返回 Work ID。')), 15_000)
  })
}

export async function launchAstraWorkStart(
  executable: string,
  workspacePath: string,
  input: WorkStartInput,
  workspaceId: string,
  callbacks: WorkLaunchCallbacks = {},
): Promise<WorkLaunchResult> {
  const goal = input.goal.trim()
  if (!goal) throw new Error('请输入目标。')
  const doneWhen = input.doneWhen.map((item) => item.trim()).filter(Boolean)
  const args = ['work', 'start', goal]
  for (const criterion of doneWhen) args.push('--done-when', criterion)
  const now = new Date().toISOString()
  const initial: WorkRecord = {
    id: 'pending',
    workspaceId,
    goal,
    doneWhen,
    status: 'unknown',
    activity: 'working',
    tasks: [],
    artifacts: [],
    createdAt: now,
    updatedAt: now,
  }
  return launchWorkProcess(executable, workspacePath, args, initial, callbacks)
}

export async function launchAstraWorkContinue(
  executable: string,
  workspacePath: string,
  existing: WorkRecord,
  message: string,
  callbacks: WorkLaunchCallbacks = {},
): Promise<WorkLaunchResult> {
  const normalized = message.trim()
  if (!normalized) throw new Error('请输入要继续任务的说明。')
  const initial: WorkRecord = {
    ...existing,
    activity: 'working',
    processNote: undefined,
    updatedAt: new Date().toISOString(),
  }
  return launchWorkProcess(executable, workspacePath, ['work', 'continue', existing.id, normalized], initial, callbacks)
}

export async function showAstraWork(executable: string, workspacePath: string, id: string, workspaceId: string, existing?: WorkRecord): Promise<WorkRecord> {
  const { stdout } = await runCli(executable, ['work', 'show', id, '--json'], workspacePath, 30_000).catch((error) => { throw cliError(error) })
  const parsed = parseJsonOutput(stdout)
  if (!parsed) throw new Error('Astra 返回了无法解析的 Work 状态。')
  return normalizeWorkRecord(parsed, { id, workspaceId, existing })
}
