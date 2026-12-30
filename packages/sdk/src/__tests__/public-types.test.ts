import { describe, expect, expectTypeOf, test } from 'vitest';
import type {
  AgentCancelledEvent,
  AgentFailedEvent,
  AgentInterruptedEvent,
  ProviderStreamDiagnostic,
  RunErrorEvent,
  RunFinishedEvent,
  RunInterruptedEvent,
  RuntimeConversationResponse,
  RuntimeTranscriptItemResponse,
  ToolCallEvent,
  WorkspaceState,
} from '../index';
import type {
  ExecutorBinding,
  WorkspaceBinding,
} from '../react';

describe('public SDK types', () => {
  test('both terminal events expose bounded provider diagnostics', () => {
    const diagnostic: ProviderStreamDiagnostic = {
      code: 'unrecognized',
      error_type: { recognized: 'server_error' },
      event_status: 503,
      fingerprint: 2 ** 52 - 1,
    };
    const error: RunErrorEvent = {
      type: 'run_error',
      message: 'failed',
      provider_diagnostic: diagnostic,
      recovery_block: 'recovery_exhausted',
    };
    const finished: RunFinishedEvent = {
      type: 'run_finished',
      provider_diagnostic: diagnostic,
      recovery_block: error.recovery_block,
    };
    expectTypeOf(error.provider_diagnostic?.policy).toEqualTypeOf<'cybersecurity' | 'content' | undefined>();
    expectTypeOf(error.provider_diagnostic?.fingerprint).toEqualTypeOf<number | undefined>();
    expectTypeOf(finished.provider_diagnostic?.fingerprint).toEqualTypeOf<number | undefined>();
    expect(finished.provider_diagnostic?.fingerprint).toBe(2 ** 52 - 1);
  });

  test('transcript and raw conversation rows expose optional model item identity', () => {
    const olderRow: RuntimeTranscriptItemResponse = {
      session_id: 'session-1',
      item_seq: 1,
      role: 'assistant',
      content: 'hello',
    };
    const rowWithId: RuntimeTranscriptItemResponse = {
      ...olderRow,
      model_item_id: 'accepted-A',
    };
    const rowWithNullId: RuntimeTranscriptItemResponse = {
      ...olderRow,
      model_item_id: null,
    };
    type RawConversationItem = Extract<
      RuntimeConversationResponse['items'][number],
      { kind: 'raw' }
    >;

    expectTypeOf(olderRow.model_item_id).toEqualTypeOf<string | null | undefined>();
    expectTypeOf(rowWithId.model_item_id).toEqualTypeOf<string | null | undefined>();
    expectTypeOf(rowWithNullId.model_item_id).toEqualTypeOf<string | null | undefined>();
    expectTypeOf<RawConversationItem['model_item_id']>().toEqualTypeOf<
      string | null | undefined
    >();
  });

  test('export execution-boundary run, tool, agent, and workspace state types', () => {
    const workspace: WorkspaceBinding = {
      kind: 'edge_workspace',
      cwd: '/repo',
      fallback_policy: 'disabled',
    };
    const executor: ExecutorBinding = {
      kind: 'orchestrator_managed',
      executor_id: 'orchestrator-managed',
      transport: 'sandbox_resident_agent',
      status: 'online',
    };
    const state: WorkspaceState = {
      sessionId: 'session-1',
      runId: 'run-1',
      runStatus: 'blocked',
      waitingFor: 'executor_offline',
      workspace,
      executor,
      transport: 'sandbox_resident_agent',
      fallbackPolicy: 'disabled',
      messages: [],
      toolCalls: [],
      followupSuggestion: null,
      isStreaming: false,
      error: null,
      plan: null,
      usage: {
        promptTokens: 0,
        completionTokens: 0,
        totalTokens: 0,
        cacheCreationTokens: 0,
        cacheReadTokens: 0,
      },
      agentEvents: [],
    };
    const toolCall: ToolCallEvent = {
      type: 'tool_call',
      tool_call: { id: 'call-1', function: { name: 'bash' } },
      workspace,
      executor,
      transport: 'sandbox_resident_agent',
      fallback_policy: 'disabled',
    };
    const runError: RunErrorEvent = {
      type: 'run_error',
      run_id: 'run-1',
      message: 'failed',
      error_code: 'canonical_persistence_failed',
      provider_http_status: 200,
      provider_request_id: 'req_0123456789abcdef',
      stream_failure_reason: 'provider_incomplete_event',
      stream_delivery: 'tool_selection',
    };
    const runFinished: RunFinishedEvent = {
      type: 'run_finished',
      status: 'failed',
      error_kind: 'unknown',
      provider_http_status: 200,
      stream_failure_reason: 'provider_incomplete_event',
      stream_delivery: 'tool_selection',
    };
    const interrupted: RunInterruptedEvent = {
      type: 'run_interrupted',
      run_id: 'run-1',
      waiting_for: 'user_resume',
      resumable: true,
      task_board: {
        summary: '1 in-progress task',
        in_progress_count: 1,
        active_tasks: ['task-1 Review [in_progress]'],
      },
    };
    const failedAgent: AgentFailedEvent = {
      type: 'agent_failed',
      agent_id: 'agent-1',
      error: 'failed',
    };
    const cancelledAgent: AgentCancelledEvent = {
      type: 'agent_cancelled',
      agent_id: 'agent-2',
      reason: 'parent stopped',
    };
    const interruptedAgent: AgentInterruptedEvent = {
      type: 'agent_interrupted',
      agent_id: 'agent-3',
      reason: 'stop requested',
    };

    expect([
      state.workspace?.kind,
      toolCall.workspace?.kind,
      runError.message,
      runError.stream_delivery,
      runFinished.stream_delivery,
      runFinished.provider_http_status,
      interrupted.waiting_for,
      failedAgent.error,
      cancelledAgent.reason,
      interruptedAgent.type,
    ]).toEqual([
      'edge_workspace',
      'edge_workspace',
      'failed',
      'tool_selection',
      'tool_selection',
      200,
      'user_resume',
      'failed',
      'parent stopped',
      'agent_interrupted',
    ]);
  });
});
