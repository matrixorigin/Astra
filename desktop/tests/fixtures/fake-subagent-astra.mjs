#!/usr/bin/env node
import { readFileSync, renameSync, writeFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import readline from 'node:readline'

const args = process.argv.slice(2)
const statePath = process.env.ASTRA_FAKE_SUBAGENT_STATE

if (args.includes('--version')) {
  console.log('astra 0.2.15-subagent-test')
  process.exit(0)
}
if (args[0] === 'auth' && args[1] === 'status') {
  console.log(JSON.stringify({ version: 1, state: 'signed_in' }))
  process.exit(0)
}
if (args[0] === 'model' && args[1] === 'list') {
  console.log(JSON.stringify({ items: [{ name: 'test-model', description: 'Deterministic subagent model', context_window: 128000, is_active: true }] }))
  process.exit(0)
}
if (args[0] === 'session' && args[1] === 'show') {
  if (!statePath) throw new Error('ASTRA_FAKE_SUBAGENT_STATE is required.')
  console.log(readFileSync(statePath, 'utf8'))
  process.exit(0)
}

const createdAt = '2026-11-28T00:00:00.000Z'
const state = {
  session_id: 'fake-subagent-session',
  run_tree: {
    runs: [
      { run_id: 'root-run', depth: 0, status: 'running', created_at: createdAt },
      { run_id: 'child-run-a', parent_run_id: 'root-run', depth: 1, status: 'running', agent_name: '检查界面布局', created_at: createdAt },
      { run_id: 'child-run-b', parent_run_id: 'root-run', depth: 1, status: 'running', agent_name: '核对交互状态', created_at: createdAt },
    ],
  },
  transcript: { items: [] },
  run_projections: [
    {
      run_id: 'child-run-a',
      recent_events: [
        { type: 'tool_request', request_id: 'request-a-1', tool: 'read_file', args: { path: '/workspace/src/renderer/ChatContent.tsx' } },
      ],
    },
    {
      run_id: 'child-run-b',
      recent_events: [
        { type: 'tool_request', request_id: 'request-b-1', tool: 'web_fetch', args: { url: 'https://example.com/design-guidelines' } },
      ],
    },
  ],
}

function saveState() {
  if (!statePath) throw new Error('ASTRA_FAKE_SUBAGENT_STATE is required.')
  writeFileSync(`${statePath}.tmp`, JSON.stringify(state))
  renameSync(`${statePath}.tmp`, statePath)
}

function addTool(runId, id, tool, args) {
  state.run_projections.find((projection) => projection.run_id === runId).recent_events.push({ type: 'tool_request', request_id: id, tool, args })
}

function completeChild(runId, result, itemSeq) {
  const run = state.run_tree.runs.find((item) => item.run_id === runId)
  run.status = 'completed'
  state.transcript.items.push(
    { session_id: state.session_id, run_id: runId, item_seq: itemSeq, source_event_id: `${runId}-task`, role: 'user', content: run.agent_name, created_at: createdAt },
    { session_id: state.session_id, run_id: runId, item_seq: itemSeq + 1, source_event_id: `${runId}-result`, role: 'assistant', content: result, created_at: createdAt },
  )
  state.run_projections.find((projection) => projection.run_id === runId).recent_events.push(
    { type: 'text_done', model_item_id: `${runId}-result`, full_text: result },
    { type: 'run_finished', status: 'completed' },
  )
  saveState()
}

saveState()
const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
function send(frame) {
  process.stdout.write(`${JSON.stringify(frame)}\n`)
}

function startTool(description) {
  send({ jsonrpc: '2.0', method: 'item/started', params: { item: { type: 'dynamicToolCall', name: 'agent', arguments: { description } } } })
  send({ jsonrpc: '2.0', method: 'item/completed', params: { item: { type: 'dynamicToolCall', name: 'agent', durationMs: 1 } } })
}

input.on('line', (line) => {
  if (!line.trim()) return
  const frame = JSON.parse(line)
  if (frame.method === 'thread/start') {
    send({ jsonrpc: '2.0', id: frame.id, result: { thread: { id: `fake-thread-${randomUUID()}` } } })
    return
  }
  if (frame.method === 'turn/start') {
    const turnId = 'fake-subagent-turn'
    send({ jsonrpc: '2.0', id: frame.id, result: { turn: { id: turnId } } })
    setTimeout(() => {
      send({ jsonrpc: '2.0', method: 'turn/runtimeFeedback', params: { runtimeFeedback: { identity: { run_id: 'root-run' } } } })
      startTool('Spawn agent: 检查界面布局 (explore)')
      startTool('Spawn agent: 核对交互状态 (explore)')
      startTool('Send message: explore_alpha@child-run-a: 请继续检查窄屏布局')
      setTimeout(() => {
        addTool('child-run-a', 'request-a-2', 'grep', { path: '/workspace/src/renderer/styles.css', pattern: 'subagent-inline' })
        addTool('child-run-b', 'request-b-2', 'grep', { path: '/workspace/src/renderer/ChatContent.tsx', pattern: 'aria-expanded' })
        saveState()
      }, 1500)
      setTimeout(() => {
        completeChild('child-run-a', '## 布局检查完成\n\n双子智能体区域没有横向溢出，颜色和状态标签清晰。', 1)
        addTool('child-run-b', 'request-b-3', 'read_file', { path: '/workspace/tests/subagents.test.ts' })
        saveState()
      }, 5000)
      setTimeout(() => {
        completeChild('child-run-b', '交互检查完成：运行中展开，结束后收起，手动点击可以重新查看。', 3)
        state.run_tree.runs.find((run) => run.run_id === 'root-run').status = 'completed'
        saveState()
        const text = '两个子智能体均已完成，结果已汇总。'
        send({ jsonrpc: '2.0', method: 'item/agentMessage/delta', params: { delta: text } })
        send({ jsonrpc: '2.0', method: 'item/completed', params: { item: { type: 'agentMessage', text } } })
        send({ jsonrpc: '2.0', method: 'turn/completed', params: { status: 'completed', turn: { id: turnId } } })
      }, 8000)
    }, 50)
    return
  }
  if (frame.method === 'turn/interrupt') {
    send({ jsonrpc: '2.0', id: frame.id, result: {} })
    send({ jsonrpc: '2.0', method: 'turn/completed', params: { status: 'interrupted', turn: { id: 'fake-subagent-turn' } } })
    return
  }
  send({ jsonrpc: '2.0', id: frame.id, result: {} })
})
input.on('close', () => process.exit(0))
process.stdin.resume()
