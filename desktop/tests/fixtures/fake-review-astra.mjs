#!/usr/bin/env node
import { appendFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import readline from 'node:readline'

const args = process.argv.slice(2)
if (args.includes('--version')) {
  console.log('astra 0.2.15-review-hardening')
  process.exit(0)
}
if (args[0] === 'auth' && args[1] === 'status') {
  console.log(JSON.stringify({ version: 1, state: 'signed_in' }))
  process.exit(0)
}
if (args[0] === 'model' && args[1] === 'list') {
  console.log(JSON.stringify({ items: [{ name: 'test-model', description: 'Review fixture', context_window: 128000, is_active: true }] }))
  process.exit(0)
}
if (args[0] === 'work' && args[1] === 'start') {
  process.stderr.write('Work work-review-1 · branch branch-review-1\n')
  setTimeout(() => process.exit(0), 60_000)
} else if (args[0] === 'work' && args[1] === 'show') {
  console.log(JSON.stringify({
    work: { overview: { work_id: 'work-review-1', goal: { goal: 'Hold work for removal guard' }, delivery_branch: { branch_id: 'branch-review-1' }, delivery: { status: 'verification_required' } } },
    task_graph: {
      items: { entries: [{ item_id: 'task-1', objective: 'Hold for lifecycle checks', execution: { status: 'running' }, delivery: { status: 'unreported' } }] },
      dependencies: { entries: [] },
    },
  }))
  process.exit(0)
}

let sequence = 0
const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
const send = (frame) => process.stdout.write(`${JSON.stringify(frame)}\n`)
const complete = (turnId) => {
  const text = '已完成测试任务。'
  send({ jsonrpc: '2.0', method: 'item/agentMessage/delta', params: { delta: text } })
  send({ jsonrpc: '2.0', method: 'item/completed', params: { item: { type: 'agentMessage', text } } })
  send({ jsonrpc: '2.0', method: 'turn/completed', params: { status: 'completed', turn: { id: turnId } } })
}

input.on('line', (line) => {
  if (!line.trim()) return
  const frame = JSON.parse(line)
  if (frame.method === 'thread/start' || frame.method === 'thread/resume') {
    send({ jsonrpc: '2.0', id: frame.id, result: { thread: { id: `review-thread-${randomUUID()}` } } })
    return
  }
  if (frame.method === 'turn/start') {
    if (process.env.ASTRA_QA_TURN_LOG) appendFileSync(process.env.ASTRA_QA_TURN_LOG, `${JSON.stringify(frame.params)}\n`)
    const prompt = (frame.params?.input || []).map((item) => item.text || '').join('\n')
    if (prompt.includes('[reject-turn]')) {
      send({ jsonrpc: '2.0', id: frame.id, error: { code: -32000, message: 'Fixture rejected turn admission' } })
      return
    }
    const turnId = `review-turn-${++sequence}`
    send({ jsonrpc: '2.0', id: frame.id, result: { turn: { id: turnId } } })
    if (prompt.includes('[disconnect]')) {
      setTimeout(() => process.exit(2), 30)
    } else {
      setTimeout(() => complete(turnId), 40)
    }
    return
  }
  send({ jsonrpc: '2.0', id: frame.id, result: {} })
})
input.on('close', () => process.exit(0))
process.stdin.resume()
