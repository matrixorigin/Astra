#!/usr/bin/env node
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import readline from 'node:readline'

const args = process.argv.slice(2)
if (args.includes('--version')) {
  console.log('astra 0.2.15-test')
  process.exit(0)
}
if (args[0] === 'auth' && args[1] === 'status') {
  console.log(JSON.stringify({ version: 1, state: 'signed_in' }))
  process.exit(0)
}
if (args[0] === 'refresh') {
  if (process.env.ASTRA_FAKE_PROFILE_LOG) appendFileSync(process.env.ASTRA_FAKE_PROFILE_LOG, 'refresh\n')
  if (process.env.ASTRA_FAKE_PROFILE_STATE) writeFileSync(process.env.ASTRA_FAKE_PROFILE_STATE, 'ready')
  console.log('MOI credential is ready')
  process.exit(0)
}
if (args[0] === 'model' && args[1] === 'list') {
  console.log(JSON.stringify({ items: [
    { name: 'test-model', description: 'Deterministic acceptance model', context_window: 128000, is_active: true },
    { name: 'scheduled-model', description: 'Isolated scheduled task model', context_window: 128000, supported_reasoning_efforts: ['low', 'high'], is_active: true },
  ] }))
  process.exit(0)
}
if (args[0] === 'skill' && args[1] === 'list') {
  console.log(JSON.stringify({ skills: [], total: 0, next_cursor: null }))
  process.exit(0)
}
if (args[0] === 'permissions' && args[1] === 'trace') {
  process.exit(0)
}
if (args[0] === 'work') {
  const statePath = process.env.ASTRA_FAKE_WORK_STATE
  if (!statePath) process.exit(1)
  const doneWhen = []
  for (let index = 2; index < args.length; index += 1) {
    if (args[index] === '--done-when' && args[index + 1]) {
      doneWhen.push(args[index + 1])
      index += 1
    }
  }
  if (args[1] === 'start') {
    const state = { workId: 'work-test-1', branchId: 'branch-test-1', goal: args[2], doneWhen, continued: false }
    writeFileSync(statePath, JSON.stringify(state))
    process.stderr.write(`Work ${state.workId} · branch ${state.branchId}\n`)
    setTimeout(() => process.exit(0), 80)
  } else if (args[1] === 'show') {
    const state = JSON.parse(readFileSync(statePath, 'utf8'))
    console.log(JSON.stringify({
      work: {
        overview: {
          work_id: state.workId,
          goal: { goal: state.goal },
          criteria: { member_count: state.doneWhen.length },
          delivery_branch: { branch_id: state.branchId },
          delivery: {
            status: state.continued ? 'ready_for_review' : 'verification_required',
            required_criterion_count: state.doneWhen.length,
            satisfied_criterion_count: state.continued ? state.doneWhen.length : 0,
          },
        },
      },
      task_graph: {
        entries: [
          {
            item_id: 'task-1',
            objective: '实现核心改动',
            expected_result: '核心逻辑完成并通过单元测试',
            execution: { status: state.continued ? 'completed' : 'running' },
            delivery: { status: state.continued ? 'delivered' : 'unreported', summary: state.continued ? '单元测试通过' : '' },
            verification: { status: state.continued ? 'evidence_available' : 'unknown' },
          },
          {
            item_id: 'task-2',
            objective: '完成验收',
            expected_result: '窄屏与桌面验收通过',
            execution: { status: state.continued ? 'completed' : 'not_started' },
            delivery: { status: state.continued ? 'delivered' : 'unreported', summary: state.continued ? '验收完成' : '' },
            verification: { status: state.continued ? 'evidence_available' : 'unknown' },
          },
        ],
        dependencies: { entries: [{ predecessor_item_id: 'task-1', successor_item_id: 'task-2', kind: 'dependency' }] },
      },
    }))
    process.exit(0)
  } else if (args[1] === 'continue') {
    const state = JSON.parse(readFileSync(statePath, 'utf8'))
    state.continued = true
    writeFileSync(statePath, JSON.stringify(state))
    process.stderr.write(`Work ${state.workId} · branch ${state.branchId}\n`)
    setTimeout(() => process.exit(0), 80)
  } else {
    process.exit(1)
  }
}

let turnSequence = 0
const approvalsByTurn = new Map()
const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
function send(frame) {
  process.stdout.write(`${JSON.stringify(frame)}\n`)
}
function recordTurn(params) {
  if (!process.env.ASTRA_FAKE_TURN_LOG) return
  const text = (params.input || []).map((item) => item.text || '').join('\n')
  appendFileSync(process.env.ASTRA_FAKE_TURN_LOG, `${JSON.stringify({
    threadId: params.threadId,
    text,
    cwd: process.cwd(),
    model: params.model,
    permissionMode: params.permissionMode,
    automationToken: process.env.ASTRA_DESKTOP_AUTOMATION_TOKEN || '',
    collaborationSocket: process.env.ASTRA_DESKTOP_COLLABORATION_SOCKET || '',
    developerInstructions: params.developerInstructions || '',
    recordedAt: new Date().toISOString(),
    args,
  })}\n`)
}
function completeTurn(turnId, status = 'completed', responseText = '') {
  const text = responseText || (status === 'completed' ? '已完成测试任务。' : '定时任务审批被拒绝。')
  send({ jsonrpc: '2.0', method: 'item/agentMessage/delta', params: { delta: text } })
  send({ jsonrpc: '2.0', method: 'item/completed', params: { item: { type: 'agentMessage', text } } })
  send({ jsonrpc: '2.0', method: 'turn/completed', params: { status, turn: { id: turnId } } })
}

input.on('line', (line) => {
  if (!line.trim()) return
  const frame = JSON.parse(line)
  if (frame.method === 'thread/start') {
    const profileState = process.env.ASTRA_FAKE_PROFILE_STATE
    if (profileState && existsSync(profileState) && readFileSync(profileState, 'utf8') === 'pending') {
      if (process.env.ASTRA_FAKE_PROFILE_LOG) appendFileSync(process.env.ASTRA_FAKE_PROFILE_LOG, 'rejected\n')
      send({ jsonrpc: '2.0', id: frame.id, error: { message: "profile 'moi-test-ext_account' is not logged in" } })
      return
    }
    if (process.env.ASTRA_FAKE_PROFILE_LOG) appendFileSync(process.env.ASTRA_FAKE_PROFILE_LOG, 'started\n')
    send({ jsonrpc: '2.0', id: frame.id, result: { thread: { id: `fake-thread-${randomUUID()}` } } })
    return
  }
  if (frame.method === 'turn/start') {
    turnSequence += 1
    const turnId = `fake-turn-${turnSequence}`
    recordTurn(frame.params || {})
    send({ jsonrpc: '2.0', id: frame.id, result: { turn: { id: turnId } } })
    const prompt = (frame.params?.input || []).map((item) => item.text || '').join('\n')
    let responseText = ''
    if (prompt.includes('[collaboration-cli-list]')) {
      responseText = execFileSync(process.execPath, [process.env.ASTRA_DESKTOP_COLLABORATION_CLI, 'list'], {
        env: process.env,
        encoding: 'utf8',
        timeout: 10_000,
      })
    }
    if (process.env.ASTRA_FAKE_APPROVAL === '1') {
      const approvalId = `fake-approval-${turnSequence}`
      approvalsByTurn.set(approvalId, turnId)
      setTimeout(() => send({ jsonrpc: '2.0', method: 'approval/requested', params: { approval: {
        id: approvalId,
        threadId: frame.params?.threadId,
        turnId,
        tool: 'shell',
        header: '运行项目检查',
        detail: '定时任务请求执行只读检查命令。',
        reason: '需要确认工具调用。',
        args: { command: 'pnpm test' },
      } } }), 25)
      return
    }
    const delay = prompt.includes('[hold]') ? 60_000 : Number(process.env.ASTRA_FAKE_TURN_DELAY_MS || 40)
    setTimeout(() => completeTurn(turnId, 'completed', responseText), delay)
    return
  }
  if (frame.method === 'approval/respond') {
    const turnId = approvalsByTurn.get(frame.params?.approvalId)
    if (turnId) {
      approvalsByTurn.delete(frame.params.approvalId)
      setTimeout(() => completeTurn(turnId, frame.params.decision === 'deny' ? 'failed' : 'completed'), 40)
    }
    send({ jsonrpc: '2.0', id: frame.id, result: {} })
    return
  }
  send({ jsonrpc: '2.0', id: frame.id, result: {} })
})
input.on('close', () => process.exit(0))
process.stdin.resume()
