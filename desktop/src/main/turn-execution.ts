import type { DesktopSnapshot, PermissionMode, ScheduledTask } from '@shared/types'

export interface TurnExecutionContext {
  model: string
  permissionMode: PermissionMode
  reasoningEffort?: string
  scheduledTaskId?: string
  scheduledRunId?: string
}

export function resolveTurnExecutionContext(
  settings: DesktopSnapshot['settings'],
  execution?: TurnExecutionContext,
): TurnExecutionContext {
  return execution || {
    model: settings.model,
    permissionMode: settings.permissionMode,
    reasoningEffort: settings.reasoningEffort,
  }
}

export function scheduledTaskExecution(task: ScheduledTask, runId: string): TurnExecutionContext {
  return {
    model: task.model,
    permissionMode: task.permissionMode,
    reasoningEffort: task.reasoningEffort,
    scheduledTaskId: task.id,
    scheduledRunId: runId,
  }
}

interface TurnNotification {
  method: string
  params: Record<string, unknown>
}

export class TurnNotifications {
  private readonly buffered: TurnNotification[] = []
  private pending = Promise.resolve()
  private turnId = ''
  private disconnected = false
  private settled = false

  constructor(
    private readonly handle: (method: string, params: Record<string, unknown>) => Promise<void>,
    private readonly handleExit: () => Promise<void>,
    private readonly trackSettlement: (settlement: Promise<void>) => void,
    private readonly onError: (error: unknown) => void,
  ) {}

  activate(turnId: string): void {
    this.turnId = turnId
    for (const { method, params } of this.buffered) this.receive(method, params)
    this.buffered.length = 0
    if (this.disconnected) this.exit()
  }

  receive(method: string, params: Record<string, unknown>): void {
    if (this.settled) return
    if (!this.turnId) {
      this.buffered.push({ method, params })
      return
    }
    const id = (params.turn as { id?: string } | undefined)?.id
      || (params.approval as { turnId?: string } | undefined)?.turnId || params.turnId
    const terminal = method === 'turn/completed'
    if ((id && id !== this.turnId) || (terminal && id !== this.turnId)) return
    this.enqueue(() => this.handle(method, params), terminal)
  }

  exit(): void {
    if (this.settled) return
    this.disconnected = true
    if (this.turnId) this.enqueue(this.handleExit, true)
  }

  private enqueue(operation: () => Promise<void>, terminal: boolean): void {
    this.settled = terminal
    const handling = this.pending.then(operation)
    this.pending = handling.catch(this.onError)
    if (terminal) this.trackSettlement(handling)
  }
}

export function markQuietTurns(
  turns: Iterable<{ lastActivityAt: number; quiet: boolean }>,
  now: number,
  quietAfterMs: number,
): boolean {
  let changed = false
  for (const turn of turns) {
    if (turn.quiet || now - turn.lastActivityAt < quietAfterMs) continue
    turn.quiet = true
    changed = true
  }
  return changed
}
