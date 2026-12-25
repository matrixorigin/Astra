#!/usr/bin/env node
import { appendFileSync, existsSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import readline from 'node:readline'

const args = process.argv.slice(2)
if (args.includes('--version')) {
  console.log('astra 0.2.15-notifications-test')
  process.exit(0)
}
if (args[0] === 'auth' && args[1] === 'status') {
  console.log(JSON.stringify({ version: 1, state: 'signed_in' }))
  process.exit(0)
}
if (args[0] === 'model' && args[1] === 'list') {
  console.log(JSON.stringify({ items: [{ name: 'test-model', description: 'Notification acceptance model', context_window: 128000, is_active: true }] }))
  process.exit(0)
}

let turnSequence = 0
const pendingApprovals = new Map()
const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
const send = (frame) => process.stdout.write(`${JSON.stringify(frame)}\n`)
const promptText = (params) => (params.input || []).map((item) => item.text || '').join('\n')

function complete(turnId, text) {
  send({ jsonrpc: '2.0', method: 'item/agentMessage/delta', params: { delta: text } })
  send({ jsonrpc: '2.0', method: 'item/completed', params: { item: { type: 'agentMessage', text } } })
  send({ jsonrpc: '2.0', method: 'turn/completed', params: { status: 'completed', turn: { id: turnId } } })
}

input.on('line', (line) => {
  if (!line.trim()) return
  const frame = JSON.parse(line)
  const gate = process.env.ASTRA_QA_BIND_GATE
  if (frame.method === 'thread/resume' && gate && existsSync(gate)) {
    const token = String(process.pid)
    appendFileSync(`${gate}.log`, `${token}\n`)
    const timer = setInterval(() => {
      if (!existsSync(`${gate}.${token}`)) return
      clearInterval(timer)
      send({ jsonrpc: '2.0', id: frame.id, result: {} })
    }, 20)
    return
  }
  if (frame.method === 'thread/start') {
    send({ jsonrpc: '2.0', id: frame.id, result: { thread: { id: `fake-thread-${randomUUID()}` } } })
    return
  }
  if (frame.method === 'turn/start') {
    if (process.env.ASTRA_QA_TURN_LOG) appendFileSync(process.env.ASTRA_QA_TURN_LOG, `${JSON.stringify(frame.params.input)}\n`)
    turnSequence += 1
    const turnId = `fake-turn-${turnSequence}`
    const prompt = promptText(frame.params || {})
    send({ jsonrpc: '2.0', id: frame.id, result: { turn: { id: turnId } } })
    const completeTurn = () => {
      if (prompt.includes('审批')) {
        for (const [id, command] of [['prepare', 'pwd'], ['inspect', 'git status --short']]) {
          const item = { id, type: 'dynamicToolCall', name: 'shell', arguments: { description: command } }
          send({ jsonrpc: '2.0', method: 'item/started', params: { item } })
          send({ jsonrpc: '2.0', method: 'item/completed', params: { item } })
        }

        const approval = {
          id: `approval-${turnId}`,
          threadId: frame.params.threadId,
          turnId,
          tool: 'shell',
          header: '运行发布检查命令',
          reason: '命令需要你的确认',
          args: { command: 'pnpm check' },
        }
        pendingApprovals.set(approval.id, turnId)
        send({ jsonrpc: '2.0', method: 'approval/requested', params: { approval } })
      } else if (prompt.includes('失败')) {
        send({ jsonrpc: '2.0', method: 'turn/completed', params: { status: 'failed', turn: { id: turnId }, error: { message: 'Intentional acceptance failure.' } } })
      } else {
        complete(turnId, prompt.includes('协作') ? '协作结果已整理并返回。' : '任务已完成，通知验收消息已生成。')
      }
    }
    const terminalGate = process.env.ASTRA_QA_TERMINAL_GATE
    if (terminalGate && prompt === '草稿乙的最新内容') {
      const timer = setInterval(() => {
        if (!existsSync(terminalGate)) return
        clearInterval(timer)
        completeTurn()
      }, 20)
    } else {
      setTimeout(completeTurn, 60)
    }
    return
  }
  if (frame.method === 'approval/respond') {
    const approvalId = frame.params.approvalId
    const turnId = pendingApprovals.get(approvalId)
    pendingApprovals.delete(approvalId)
    send({ jsonrpc: '2.0', id: frame.id, result: {} })
    if (turnId) setTimeout(() => complete(turnId, '审批已通过，任务完成。'), 40)
    return
  }
  send({ jsonrpc: '2.0', id: frame.id, result: {} })
})

input.on('close', () => process.exit(0))
process.stdin.resume()
