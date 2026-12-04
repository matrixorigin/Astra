import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { AstraProcess } from '../src/main/astra-process'
import { pauseRunningTurns } from '../src/main/turn-shutdown'

const fixture = fileURLToPath(new URL('./fixtures/fake-close-astra.mjs', import.meta.url))

interface TestTurn {
  conversationId: string
  threadId: string
  turnId: string
  process: AstraProcess
}

interface FakeState {
  activeThreadId: string | null
  activeTurnId: string | null
  interruptCount: number
}

describe('running task close and restart', () => {
  let root = ''
  let statePath = ''
  let processes: AstraProcess[] = []

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-close-running-tasks-'))
    statePath = path.join(root, 'active-run.json')
  })

  afterEach(async () => {
    await Promise.all(processes.map((current) => current.stop()))
    processes = []
    await rm(root, { recursive: true, force: true })
  })

  async function startProcess(): Promise<AstraProcess> {
    const current = new AstraProcess('fake-astra', root, 'test-model', (_command, args, options) => (
      spawn(process.execPath, [fixture, ...args], options) as ChildProcessWithoutNullStreams
    ), [], { environment: { ASTRA_FAKE_CLOSE_STATE: statePath } })
    processes.push(current)
    await current.start()
    return current
  }

  async function state(): Promise<FakeState> {
    return JSON.parse(await readFile(statePath, 'utf8')) as FakeState
  }

  it('pauses the active turn and continues the same thread after a process restart', async () => {
    const firstProcess = await startProcess()
    const started = await firstProcess.request('turn/start', { threadId: 'thread-1' })
    const turnId = (started.turn as { id: string }).id
    const activeTurns = new Map<string, TestTurn>()
    const settlements = new Set<Promise<void>>()
    const active: TestTurn = {
      conversationId: 'conversation-1',
      threadId: 'thread-1',
      turnId,
      process: firstProcess,
    }
    activeTurns.set(active.conversationId, active)

    firstProcess.events.on('notification', (method: string) => {
      if (method !== 'turn/completed') return
      const settlement = (async () => {
        activeTurns.delete(active.conversationId)
        await firstProcess.stop()
      })()
      settlements.add(settlement)
      void settlement.then(() => settlements.delete(settlement))
    })

    await pauseRunningTurns({
      activeTurns,
      startingTurns: new Set(),
      settlements,
      interruptTurn: (turn) => turn.process.request('turn/interrupt', {
        threadId: turn.threadId,
        turnId: turn.turnId,
      }).then(() => undefined),
    })

    expect(await state()).toMatchObject({ activeThreadId: null, activeTurnId: null, interruptCount: 1 })
    expect(activeTurns.size).toBe(0)
    expect(settlements.size).toBe(0)

    const restartedProcess = await startProcess()
    await restartedProcess.request('thread/resume', { threadId: 'thread-1' })
    await expect(restartedProcess.request('turn/start', { threadId: 'thread-1' })).resolves.toMatchObject({
      turn: { id: 'fake-close-turn-1' },
    })
    expect((await state()).activeThreadId).toBe('thread-1')

    await restartedProcess.request('turn/interrupt', {
      threadId: 'thread-1',
      turnId: 'fake-close-turn-1',
    })
    expect((await state()).interruptCount).toBe(2)
  })
})
