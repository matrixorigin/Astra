#!/usr/bin/env node
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs'
import readline from 'node:readline'

const args = process.argv.slice(2)
const statePath = process.env.ASTRA_FAKE_LOGIN_STATE
const behaviorPath = process.env.ASTRA_FAKE_LOGIN_BEHAVIOR
const logPath = process.env.ASTRA_FAKE_LOGIN_LOG

function signedIn() {
  return statePath && readFileSync(statePath, 'utf8').trim() === 'signed-in'
}

if (args.includes('--version')) {
  console.log('astra 0.2.15-login-test')
  process.exit(0)
}

if (args[0] === 'auth' && args[1] === 'status') {
  if (!args.includes('--json')) process.exit(1)
  const state = readFileSync(statePath, 'utf8').trim()
  console.log(state === 'malformed'
    ? 'Unable to check whether the user is signed in.'
    : JSON.stringify({ version: 1, state: signedIn() ? 'signed_in' : 'signed_out' }))
  process.exit(0)
}

if (args[0] === 'model' && args[1] === 'list') {
  console.log(JSON.stringify({
    items: signedIn()
      ? [{ name: 'login-test-model', description: 'Available after login', context_window: 128000, is_active: true }]
      : [],
  }))
  process.exit(0)
}

if (args[0] === 'skill' && args[1] === 'list') {
  console.log(JSON.stringify({ skills: [], total: 0, next_cursor: null }))
  process.exit(0)
}

if (args[0] === 'permissions' && args[1] === 'trace') process.exit(0)

if (args[0] === 'login') {
  if (logPath) appendFileSync(logPath, 'login\n')
  const behavior = behaviorPath ? readFileSync(behaviorPath, 'utf8').trim() : 'succeed'
  if (behavior === 'fail') {
    process.stderr.write('模拟浏览器启动失败\n')
    process.exitCode = 1
  } else {
    setTimeout(() => {
      writeFileSync(statePath, 'signed-in')
      process.exit(0)
    }, Number(process.env.ASTRA_FAKE_LOGIN_DELAY_MS || 1_200))
  }
} else if (args.at(-2) === 'serve' && args.at(-1) === 'stdio' && signedIn()) {
  const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
  const send = (frame) => process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', ...frame })}\n`)
  input.on('line', (line) => {
    if (!line.trim()) return
    const frame = JSON.parse(line)
    if (frame.method === 'thread/start') {
      send({ id: frame.id, result: { thread: { id: 'login-test-thread' } } })
    } else if (frame.method === 'turn/start') {
      const turn = { id: 'login-test-turn' }
      send({ id: frame.id, result: { turn } })
      send({ method: 'item/completed', params: { item: { type: 'agentMessage', text: '登录后首轮对话完成。' } } })
      send({ method: 'turn/completed', params: { turn, status: 'completed' } })
    } else if (frame.id !== undefined) {
      send({ id: frame.id, result: {} })
    }
  })
} else {
  process.exit(1)
}
