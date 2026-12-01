import { describe, expect, it } from 'vitest'
import type { RunStep } from '@shared/types'
import { completeMessageStep, completeRunningSteps, completeToolStep, startMessageStep, startToolStep, stepDefinitionForTool, updateThinkingStep } from '../src/main/run-steps'

const startedAt = '2026-11-27T00:00:00.000Z'
const completedAt = '2026-11-27T00:00:01.500Z'

describe('run steps', () => {
  it('classifies real Astra tool names into readable step kinds', () => {
    expect(stepDefinitionForTool('read_file')).toEqual({ kind: 'read', title: '读取文件' })
    expect(stepDefinitionForTool('grep')).toEqual({ kind: 'search', title: '搜索内容' })
    expect(stepDefinitionForTool('bash')).toEqual({ kind: 'command', title: '终端命令' })
    expect(stepDefinitionForTool('str_replace')).toEqual({ kind: 'edit', title: '修改文件' })
    expect(stepDefinitionForTool('web_fetch')).toEqual({ kind: 'web', title: '网页操作' })
    expect(stepDefinitionForTool('astra-desktop-automate desktop_click')).toEqual({ kind: 'tool', title: '桌面自动化' })
    expect(stepDefinitionForTool('agent')).toEqual({ kind: 'subagent', title: '子智能体' })
  })

  it('closes the previous running step when a tool starts', () => {
    const steps: RunStep[] = []
    updateThinkingStep(steps, '分析任务', startedAt, 'thinking')
    startToolStep(steps, 'read_file', 'Reading: App.tsx', completedAt, 'read')
    expect(steps.map((step) => step.status)).toEqual(['completed', 'running'])
    expect(steps[1].detail).toBe('Reading: App.tsx')
  })

  it('keeps a subagent step running while the parent waits or uses other tools', () => {
    const steps: RunStep[] = []
    startToolStep(steps, 'agent', 'Spawn agent: Research', startedAt, 'agent-1')
    startToolStep(steps, 'agent', 'Agent: wait', completedAt, 'agent-2')
    expect(steps[0].status).toBe('running')
    expect(steps[1].status).toBe('running')
    completeRunningSteps(steps, 'completed', completedAt)
    expect(steps.every((step) => step.status === 'completed')).toBe(true)
  })

  it('completes the matching running tool step with its duration', () => {
    const steps: RunStep[] = []
    startToolStep(steps, 'bash', '$ printf ok', startedAt, 'bash-1')
    startToolStep(steps, 'read_file', 'Reading: file', startedAt, 'read-1')
    expect(steps[0].status).toBe('completed')
    startToolStep(steps, 'bash', '$ printf done', startedAt, 'bash-2')
    completeToolStep(steps, 'bash', 25, completedAt)
    expect(steps[2].status).toBe('completed')
    expect(steps[2].durationMs).toBe(25)
  })

  it('marks message and remaining steps complete', () => {
    const steps: RunStep[] = []
    updateThinkingStep(steps, '思考', startedAt, 'thinking')
    startMessageStep(steps, completedAt, 'message')
    expect(steps.map((step) => step.status)).toEqual(['completed', 'running'])
    completeMessageStep(steps, completedAt)
    expect(steps.every((step) => step.status === 'completed')).toBe(true)
    completeRunningSteps(steps, 'failed', completedAt)
    expect(steps.every((step) => step.status === 'completed')).toBe(true)
  })
})
