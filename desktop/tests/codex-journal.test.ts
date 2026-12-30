import { describe, expect, it } from 'vitest'
import { parseCodexJournal } from '../src/main/codex-journal'

async function* lines(records: Array<Record<string, unknown>>): AsyncGenerator<string> {
  for (const record of records) yield JSON.stringify(record)
}

const meta = {
  id: 'thread-1',
  title: '',
  cwd: '/tmp/project',
  model: 'unknown',
  createdAt: '2026-11-26T10:00:00.000Z',
  updatedAt: '2026-11-26T10:00:00.000Z',
}

describe('parseCodexJournal', () => {
  it('imports user messages, assistant text, tools and token usage', async () => {
    const parsed = await parseCodexJournal(lines([
      { type: 'session_meta', timestamp: meta.createdAt },
      { type: 'turn_context', timestamp: meta.createdAt, payload: { model: 'gpt-6.2-sol' } },
      { type: 'response_item', timestamp: '2026-11-26T10:01:00.000Z', payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: '检查项目' }] } },
      { type: 'response_item', timestamp: '2026-11-26T10:01:01.000Z', payload: { type: 'function_call', call_id: 'call-1', name: 'shell', arguments: '{"command":"pwd"}' } },
      { type: 'response_item', timestamp: '2026-11-26T10:01:02.000Z', payload: { type: 'function_call_output', call_id: 'call-1', output: '/tmp/project' } },
      { type: 'token_usage_record', timestamp: '2026-11-26T10:01:03.000Z', payload: { usage: { input_tokens: 120, output_tokens: 8 } } },
      { type: 'response_item', timestamp: '2026-11-26T10:01:04.000Z', payload: { type: 'message', role: 'assistant', content: [{ type: 'output_text', text: '检查完成' }] } },
    ]), meta)

    expect(parsed.title).toBe('检查项目')
    expect(parsed.model).toBe('gpt-6.2-sol')
    expect(parsed.messages.map((message) => message.role)).toEqual(['user', 'assistant'])
    expect(parsed.messages[1].tools).toEqual([
      { id: 'call-1', name: 'shell', description: 'pwd', status: 'completed' },
    ])
    expect(parsed.messages[1].usage).toEqual({ input: 120, output: 8 })
    expect(parsed.messages[1].model).toBe('gpt-6.2-sol')
  })

  it('skips developer instructions and Codex context wrappers', async () => {
    const parsed = await parseCodexJournal(lines([
      { type: 'response_item', timestamp: meta.createdAt, payload: { type: 'message', role: 'developer', content: [{ type: 'input_text', text: 'system prompt' }] } },
      { type: 'response_item', timestamp: meta.createdAt, payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: '<environment_context>cwd</environment_context>' }] } },
      { type: 'response_item', timestamp: meta.updatedAt, payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: '真实问题' }] } },
    ]), meta)

    expect(parsed.messages).toHaveLength(1)
    expect(parsed.messages[0].text).toBe('真实问题')
  })

  it('marks unfinished tool calls as failed instead of running', async () => {
    const parsed = await parseCodexJournal(lines([
      { type: 'response_item', timestamp: meta.createdAt, payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: '运行命令' }] } },
      { type: 'response_item', timestamp: meta.updatedAt, payload: { type: 'custom_tool_call', call_id: 'call-2', name: 'exec', input: '{"command":"false"}' } },
    ]), meta)

    expect(parsed.messages[1].tools[0].status).toBe('failed')
  })
})
