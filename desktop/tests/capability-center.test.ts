import { describe, expect, it } from 'vitest'
import type { Conversation } from '@shared/types'
import { buildCapabilityCallLogs, parsePermissionTrace } from '../src/main/capability-center'
import { sanitizeOperationDetail } from '../src/main/capability-events'

describe('capability center logs', () => {
  it('derives a local tool log and its failure reason', () => {
    const conversation: Conversation = {
      id: 'conversation-1',
      workspaceId: 'workspace-1',
      title: '测试会话',
      model: 'test-model',
      createdAt: '2026-11-27T04:00:00.000Z',
      updatedAt: '2026-11-27T04:01:00.000Z',
      messages: [
        {
          id: 'message-1',
          role: 'user',
          text: '运行工具',
          createdAt: '2026-11-27T04:00:00.000Z',
          tools: [],
          steps: [{
            id: 'step-1',
            kind: 'tool',
            title: '工具调用',
            detail: '调用说明',
            status: 'failed',
            startedAt: '2026-11-27T04:00:30.000Z',
            completedAt: '2026-11-27T04:00:31.000Z',
            durationMs: 1000,
            toolName: 'mcp__example_server__inspect',
          }],
        },
        {
          id: 'message-2',
          role: 'system',
          text: '目标 MCP 服务返回超时。',
          createdAt: '2026-11-27T04:00:31.000Z',
          status: 'failed',
          tools: [],
        },
      ],
    }

    expect(buildCapabilityCallLogs([conversation])).toMatchObject([{
      id: 'step-1',
      source: 'MCP · example_server',
      tool: 'mcp__example_server__inspect',
      conversationTitle: '测试会话',
      status: 'failed',
      failureReason: '目标 MCP 服务返回超时。',
    }])
  })

  it('normalizes permission audit events', () => {
    expect(parsePermissionTrace(`{"id":"audit-1","created_at":"2026-11-27T04:00:00.000Z","tool":"Bash","action":"approved"}`)).toEqual([{
      id: 'audit-1',
      createdAt: '2026-11-27T04:00:00.000Z',
      summary: 'approved',
    }])
  })

  it('redacts credential-like values before operation details are stored', () => {
    expect(sanitizeOperationDetail('{"api_key":"plain-secret"} Bearer abc123')).not.toMatch(/plain-secret|abc123/)
  })
})
