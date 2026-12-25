#!/usr/bin/env node
import { randomUUID } from 'node:crypto'
import { existsSync, readFileSync, writeFileSync } from 'node:fs'
import readline from 'node:readline'

const args = process.argv.slice(2)
if (args.includes('--version')) {
  console.log('astra 0.2.15-close-test')
  process.exit(0)
}
if (args[0] === 'auth' && args[1] === 'status') {
  console.log(JSON.stringify({ version: 1, state: 'signed_in' }))
  process.exit(0)
}
if (args[0] === 'model' && args[1] === 'list') {
  console.log(JSON.stringify({ items: [{ name: 'test-model', description: 'Close guard acceptance model', context_window: 128000, is_active: true }] }))
  process.exit(0)
}

const statePath = process.env.ASTRA_FAKE_CLOSE_STATE
if (!statePath) throw new Error('ASTRA_FAKE_CLOSE_STATE is required.')

function readState() {
  if (!existsSync(statePath)) return { activeThreadId: null, activeTurnId: null, interruptCount: 0 }
  return JSON.parse(readFileSync(statePath, 'utf8'))
}

function writeState(state) {
  writeFileSync(statePath, `${JSON.stringify(state, null, 2)}\n`)
}

function send(frame) {
  process.stdout.write(`${JSON.stringify(frame)}\n`)
}

let turnSequence = 0
const input = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
input.on('line', (line) => {
  if (!line.trim()) return
  const frame = JSON.parse(line)
  if (frame.method === 'thread/start') {
    send({ jsonrpc: '2.0', id: frame.id, result: { thread: { id: `fake-close-thread-${randomUUID()}` } } })
    return
  }
  if (frame.method === 'turn/start') {
    const state = readState()
    const threadId = frame.params.threadId
    if (state.activeThreadId) {
      send({
        jsonrpc: '2.0',
        id: frame.id,
        error: { code: -32600, message: '[invalid_request] Error: session already has an active run' },
      })
      return
    }
    turnSequence += 1
    const turnId = `fake-close-turn-${turnSequence}`
    writeState({ ...state, activeThreadId: threadId, activeTurnId: turnId })
    send({ jsonrpc: '2.0', id: frame.id, result: { turn: { id: turnId } } })
    return
  }
  if (frame.method === 'turn/interrupt') {
    const state = readState()
    const threadId = frame.params.threadId
    const turnId = frame.params.turnId
    if (state.activeThreadId === threadId && state.activeTurnId === turnId) {
      writeState({ activeThreadId: null, activeTurnId: null, interruptCount: state.interruptCount + 1 })
    }
    send({ jsonrpc: '2.0', id: frame.id, result: {} })
    setTimeout(() => {
      send({ jsonrpc: '2.0', method: 'turn/completed', params: { status: 'interrupted', turn: { id: turnId } } })
    }, 20)
    return
  }
  send({ jsonrpc: '2.0', id: frame.id, result: {} })
})
input.on('close', () => process.exit(0))
process.stdin.resume()
