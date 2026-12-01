import type { RunStep, RunStepKind, ToolStatus } from '@shared/types'

const MAX_DETAIL_CHARS = 2000

export function stepDefinitionForTool(name: string): { kind: RunStepKind; title: string } {
  const normalized = name.toLowerCase()
  if (normalized === 'agent' || normalized.includes('spawn_agent')) {
    return { kind: 'subagent', title: '子智能体' }
  }
  if (normalized.includes('read') || normalized.includes('list_dir') || normalized.includes('glob')) {
    return { kind: 'read', title: '读取文件' }
  }
  if (normalized.includes('search') || normalized.includes('grep') || normalized.includes('find')) {
    return { kind: 'search', title: '搜索内容' }
  }
  if (normalized.includes('bash') || normalized.includes('shell') || normalized.includes('exec') || normalized.includes('run_script')) {
    return { kind: 'command', title: '终端命令' }
  }
  if (normalized.includes('write') || normalized.includes('edit') || normalized.includes('replace') || normalized.includes('patch')) {
    return { kind: 'edit', title: '修改文件' }
  }
  if (normalized.includes('web') || normalized.includes('browser')) {
    return { kind: 'web', title: '网页操作' }
  }
  if (normalized.includes('desktop') || normalized.includes('gui')) {
    return { kind: 'tool', title: '桌面自动化' }
  }
  return { kind: 'tool', title: name || '工具调用' }
}

export function startToolStep(
  steps: RunStep[],
  name: string,
  description: string,
  now: string,
  id: string,
): RunStep {
  completeRunningSteps(steps, 'completed', now, 'subagent')
  const definition = stepDefinitionForTool(name)
  const step: RunStep = {
    id,
    kind: definition.kind,
    title: definition.title,
    detail: description.slice(0, MAX_DETAIL_CHARS),
    status: 'running',
    startedAt: now,
    toolName: name,
  }
  steps.push(step)
  return step
}

export function completeToolStep(
  steps: RunStep[],
  name: string,
  durationMs: number | undefined,
  now: string,
  status: ToolStatus = 'completed',
): void {
  const step = [...steps].reverse().find((item) => item.toolName === name && item.status === 'running')
  if (step) finishStep(step, status, now, durationMs)
}

export function updateThinkingStep(steps: RunStep[], delta: string, now: string, id: string): RunStep {
  let step = [...steps].reverse().find((item) => item.kind === 'thinking' && item.status === 'running')
  if (!step) {
    step = { id, kind: 'thinking', title: '思考', status: 'running', startedAt: now, detail: '' }
    steps.push(step)
  }
  step.detail = `${step.detail || ''}${delta}`.trim().slice(0, MAX_DETAIL_CHARS)
  return step
}

export function startMessageStep(steps: RunStep[], now: string, id: string): void {
  completeRunningSteps(steps, 'completed', now, 'subagent')
  if (!steps.some((item) => item.kind === 'message' && item.status === 'running')) {
    steps.push({ id, kind: 'message', title: '生成回答', status: 'running', startedAt: now })
  }
}

export function completeMessageStep(steps: RunStep[], now: string): void {
  const step = [...steps].reverse().find((item) => item.kind === 'message' && item.status === 'running')
  if (step) finishStep(step, 'completed', now)
}

export function completeRunningSteps(steps: RunStep[], status: ToolStatus, now: string, excludeKind?: RunStepKind): void {
  for (const step of steps) {
    if (step.status === 'running' && step.kind !== excludeKind) finishStep(step, status, now)
  }
}

function finishStep(step: RunStep, status: ToolStatus, now: string, durationMs?: number): void {
  step.status = status
  step.completedAt = now
  step.durationMs = durationMs ?? Math.max(0, new Date(now).getTime() - new Date(step.startedAt).getTime())
}
