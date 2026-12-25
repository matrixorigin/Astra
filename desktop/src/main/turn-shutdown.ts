import { delay } from './turn-recovery'

interface TurnShutdownOptions<T> {
  activeTurns: ReadonlyMap<string, T>
  startingTurns: ReadonlySet<string>
  settlements: ReadonlySet<Promise<void>>
  interruptTurn(turn: T): Promise<void>
  timeoutMs?: number
  pollMs?: number
}

export function countRunningTasks(conversationIds: readonly string[], workProcesses: ReadonlyMap<string, unknown>): number {
  return conversationIds.length + workProcesses.size
}

export async function pauseRunningTurns<T>({
  activeTurns,
  startingTurns,
  settlements,
  interruptTurn,
  timeoutMs = 120_000,
  pollMs = 25,
}: TurnShutdownOptions<T>): Promise<void> {
  const interruptRequested = new Set<T>()
  const deadline = Date.now() + timeoutMs

  while (activeTurns.size > 0 || startingTurns.size > 0 || settlements.size > 0) {
    const pending = [...activeTurns.values()].filter((turn) => !interruptRequested.has(turn))
    if (pending.length > 0) {
      await Promise.all(pending.map(async (turn) => {
        interruptRequested.add(turn)
        await interruptTurn(turn)
      }))
      continue
    }

    if (Date.now() >= deadline) {
      throw new Error('暂停任务超时。Astra Desktop 未退出，请稍后重试。')
    }

    if (settlements.size > 0) {
      await Promise.race([Promise.all([...settlements]), delay(pollMs)])
    } else {
      await delay(pollMs)
    }
  }
}
