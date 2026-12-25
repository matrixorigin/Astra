import { describe, expect, it } from 'vitest'
import type { Conversation, RunStep } from '@shared/types'
import { applySubagentInspection, applySubagentStatusToParentStep, isSubagentControlAction, linkSubagentStep, messagesForRun, parseAstraSessionInspection, subagentStatus } from '../src/main/subagents'

const inspection = {
  run_tree: {
    runs: [
      { run_id: 'root', depth: 0, status: 'running' },
      { run_id: 'child', parent_run_id: 'root', depth: 1, status: 'completed', agent_name: 'Research agent', created_at: '2026-11-27T00:00:00Z' },
    ],
  },
  run_projections: [{
    run_id: 'child',
    recent_events: [
      { type: 'tool_request', request_id: 'request-1', tool: 'read_file', args: { path: '/workspace/acceptance.md' } },
      { type: 'text_done', model_item_id: 'message-1', full_text: 'Findings ready' },
    ],
  }],
  transcript: {
    items: [
      { session_id: 'session', run_id: 'child', item_seq: 1, role: 'user', content: 'Research the topic', created_at: '2026-11-27T00:00:00Z' },
      { session_id: 'session', run_id: 'child', item_seq: 2, role: 'assistant', content: 'Findings ready', created_at: '2026-11-27T00:00:01Z' },
      { session_id: 'session', run_id: 'root', item_seq: 3, role: 'assistant', content: 'Parent answer', created_at: '2026-11-27T00:00:02Z' },
    ],
  },
}

function subagent(): Conversation {
  return {
    id: 'subagent-1',
    workspaceId: 'workspace',
    title: 'Pending agent',
    model: 'test-model',
    messages: [],
    createdAt: '2026-11-27T00:00:00Z',
    updatedAt: '2026-11-27T00:00:00Z',
    source: 'astra',
    sideTask: true,
    parentId: 'parent',
    subagent: { name: 'Pending agent', description: 'Research', status: 'running', stepId: 'step-1' },
  }
}

describe('Astra subagent inspection', () => {
  it('parses child runs and groups transcript messages by run', () => {
    const parsed = parseAstraSessionInspection(inspection)
    expect(parsed.runs).toEqual([{ runId: 'root', parentRunId: undefined, depth: 0, name: undefined, status: 'running', createdAt: undefined }, {
      runId: 'child', parentRunId: 'root', depth: 1, name: 'Research agent', status: 'completed', createdAt: '2026-11-27T00:00:00Z',
    }])
    expect(messagesForRun(parsed, 'child').map((message) => message.text)).toEqual(['Research the topic', 'Findings ready'])
    expect(messagesForRun(parsed, 'child')[1].steps?.[0]).toMatchObject({ kind: 'read', title: '读取文件', detail: '/workspace/acceptance.md' })
    expect(messagesForRun(parsed, 'root').map((message) => message.text)).toEqual(['Parent answer'])
  })

  it('shows live tool activity before the running child has a persisted transcript', () => {
    const parsed = parseAstraSessionInspection({
      run_tree: { runs: [{ run_id: 'child', parent_run_id: 'root', depth: 1, status: 'running', created_at: '2026-11-27T00:00:00Z' }] },
      transcript: { items: [] },
      run_projections: [{
        run_id: 'child',
        recent_events: [
          { type: 'tool_request', request_id: 'request-1', tool: 'web_fetch', args: { url: 'https://example.com/source' } },
          { type: 'tool_request', request_id: 'request-2', tool: 'grep', args: { path: '/workspace/source.md', pattern: 'evidence' } },
        ],
      }],
    })
    const messages = messagesForRun(parsed, 'child')
    expect(messages).toHaveLength(1)
    expect(messages[0].steps?.map((step) => step.title)).toEqual(['网页操作', '搜索内容'])
    expect(messages[0].steps?.[1].detail).toBe('evidence · /workspace/source.md')
  })

  it('distinguishes spawn calls from wait and result-control calls', () => {
    expect(isSubagentControlAction('Agent: wait')).toBe(true)
    expect(isSubagentControlAction('Agent: get_result')).toBe(true)
    expect(isSubagentControlAction('Send message: explore_123: continue')).toBe(true)
    expect(isSubagentControlAction('Spawn agent: Research')).toBe(false)
  })

  it('maps Astra run statuses to desktop subagent statuses', () => {
    expect(subagentStatus('completed')).toBe('completed')
    expect(subagentStatus('failed')).toBe('failed')
    expect(subagentStatus('cancelled')).toBe('stopped')
    expect(subagentStatus('running')).toBe('running')
  })

  it('updates the subagent card with canonical transcript and result', () => {
    const parsed = parseAstraSessionInspection(inspection)
    const conversation = subagent()
    expect(applySubagentInspection(conversation, parsed.runs[1], messagesForRun(parsed, 'child'), '2026-11-27T00:00:03Z')).toBe(true)
    expect(conversation.title).toBe('Research agent')
    expect(conversation.subagent).toMatchObject({ status: 'completed', runId: 'child', parentRunId: 'root', result: 'Findings ready' })
    expect(conversation.messages).toHaveLength(2)
  })

  it('keeps the parent card running until the child reaches a terminal state', () => {
    const parent: Conversation = {
      ...subagent(),
      id: 'parent',
      messages: [{
        id: 'assistant', role: 'assistant', text: '', createdAt: '2026-11-27T00:00:00Z', status: 'streaming', tools: [],
        steps: [{ id: 'step-1', kind: 'subagent', title: '子智能体', status: 'running', startedAt: '2026-11-27T00:00:00Z', toolName: 'agent' }],
      }],
    }
    const child = subagent()
    child.subagent!.status = 'completed'
    expect(applySubagentStatusToParentStep(parent, child, '2026-11-27T00:00:03Z')).toBe(true)
    expect(parent.messages[0].steps?.[0]).toMatchObject({ status: 'completed', durationMs: 3000 })
  })

  it('links a parent run step to its subagent conversation', () => {
    const steps: RunStep[] = [{ id: 'step-1', kind: 'subagent', title: '子智能体', status: 'running', startedAt: '2026-11-27T00:00:00Z' }]
    linkSubagentStep(steps, 'step-1', 'subagent-1')
    expect(steps[0].subagentConversationId).toBe('subagent-1')
  })
})
