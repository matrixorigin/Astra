import { afterEach, describe, expect, it, vi } from 'vitest'
import { countRunningTasks, pauseRunningTurns } from '../src/main/turn-shutdown'

afterEach(() => {
  vi.useRealTimers()
})

describe('running task count', () => {
  it('includes both conversations and Work processes', () => {
    expect(countRunningTasks(['chat-a', 'chat-b'], new Map([['work-a', {}]]))).toBe(3)
    expect(countRunningTasks([], new Map([['work-a', {}]]))).toBe(1)
  })
})

describe('pauseRunningTurns', () => {
  it('returns immediately when no tasks are running', async () => {
    const interruptTurn = vi.fn()
    await pauseRunningTurns({
      activeTurns: new Map(),
      startingTurns: new Set(),
      settlements: new Set(),
      interruptTurn,
    })
    expect(interruptTurn).not.toHaveBeenCalled()
  })

  it('interrupts every active task and waits for settlement before returning', async () => {
    const first = { id: 'first' }
    const second = { id: 'second' }
    const activeTurns = new Map([
      [first.id, first],
      [second.id, second],
    ])
    const settlements = new Set<Promise<void>>()
    let finishSettlement: (() => void) | undefined
    const interruptTurn = vi.fn().mockImplementation(async (turn: { id: string }) => {
      activeTurns.delete(turn.id)
      if (turn.id === second.id) {
        const settlement = new Promise<void>((resolve) => {
          finishSettlement = resolve
        })
        settlements.add(settlement)
        void settlement.then(() => settlements.delete(settlement))
      }
    })

    let paused = false
    const pausing = pauseRunningTurns({
      activeTurns,
      startingTurns: new Set(),
      settlements,
      interruptTurn,
      pollMs: 1,
    }).then(() => {
      paused = true
    })

    await vi.waitFor(() => expect(interruptTurn).toHaveBeenCalledTimes(2))
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(paused).toBe(false)

    finishSettlement?.()
    await pausing
    expect(paused).toBe(true)
  })

  it('waits for a starting task to become active and then interrupts it', async () => {
    vi.useFakeTimers()
    const turn = { id: 'starting' }
    const activeTurns = new Map<string, typeof turn>()
    const startingTurns = new Set([turn.id])
    const interruptTurn = vi.fn().mockImplementation(async () => {
      activeTurns.delete(turn.id)
      startingTurns.delete(turn.id)
    })

    const pausing = pauseRunningTurns({
      activeTurns,
      startingTurns,
      settlements: new Set(),
      interruptTurn,
      pollMs: 10,
    })
    await vi.advanceTimersByTimeAsync(25)
    expect(interruptTurn).not.toHaveBeenCalled()

    activeTurns.set(turn.id, turn)
    await vi.advanceTimersByTimeAsync(10)
    await pausing
    expect(interruptTurn).toHaveBeenCalledWith(turn)
  })

  it('fails instead of exiting while a task is still running', async () => {
    vi.useFakeTimers()
    const pausing = pauseRunningTurns({
      activeTurns: new Map(),
      startingTurns: new Set(['starting']),
      settlements: new Set(),
      interruptTurn: vi.fn(),
      timeoutMs: 50,
      pollMs: 10,
    })
    const rejection = expect(pausing).rejects.toThrow('Astra Desktop 未退出')

    await vi.advanceTimersByTimeAsync(50)
    await rejection
  })
})
