import { describe, expect, it, vi } from 'vitest'
import type { ScheduledTask, ScheduledTaskInput, ScheduledTaskRun } from '@shared/types'
import {
  ScheduledTaskService,
  type ScheduledTaskClock,
  type ScheduledTaskRunSnapshot,
  type ScheduledTaskStoreData,
} from '../src/main/scheduled-task-service'
import { SCHEDULE_APPROVAL_TIMEOUT_MS, SCHEDULE_POLL_INTERVAL_MS } from '../src/main/task-schedule'

const localIso = (value: string): string => new Date(value).toISOString()

class FakeClock implements ScheduledTaskClock {
  private time = new Date('2026-01-01T12:00:00.000Z')
  private nextTimer = 1
  private readonly timers = new Map<number, { at: number; callback: () => void }>()

  now(): Date { return new Date(this.time) }
  setTimeout(callback: () => void, delayMs: number): number {
    const id = this.nextTimer++
    this.timers.set(id, { at: this.time.getTime() + delayMs, callback })
    return id
  }
  clearTimeout(handle: unknown): void { this.timers.delete(handle as number) }
  advance(ms: number): void {
    const target = this.time.getTime() + ms
    while (true) {
      const next = [...this.timers.entries()]
        .filter(([, timer]) => timer.at <= target)
        .sort((a, b) => a[1].at - b[1].at)[0]
      if (!next) break
      const [id, timer] = next
      this.timers.delete(id)
      this.time = new Date(timer.at)
      timer.callback()
    }
    this.time = new Date(target)
  }
  get timerCount(): number { return this.timers.size }
}

class FakeStore {
  readonly data: ScheduledTaskStoreData
  readonly saves: ScheduledTaskStoreData[] = []

  constructor(data: Partial<ScheduledTaskStoreData> = {}) {
    this.data = {
      scheduledTasks: [],
      scheduledRuns: [],
      workspaces: [{ id: 'workspace-a' }, { id: 'workspace-b' }],
      conversations: [],
      ...data,
    }
  }

  getCurrent(): ScheduledTaskStoreData { return this.data }
  async save(): Promise<void> { this.saves.push(structuredClone(this.data)) }
}

function deferred(): { promise: Promise<void>; resolve: () => void; reject: (error: Error) => void } {
  let resolve!: () => void
  let reject!: (error: Error) => void
  const promise = new Promise<void>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

function input(overrides: Partial<ScheduledTaskInput> = {}): ScheduledTaskInput {
  return {
    name: 'Morning report',
    prompt: 'Prepare the report',
    workspaceId: 'workspace-a',
    model: 'test-model',
    reasoningEffort: 'high',
    permissionMode: 'prompt',
    schedule: { kind: 'interval', everyMinutes: 60, anchorAt: '2026-01-01T11:00:00.000Z' },
    ...overrides,
  }
}

function task(overrides: Partial<ScheduledTask> = {}): ScheduledTask {
  return {
    id: 'task-a',
    ...input(),
    enabled: true,
    nextRunAt: '2026-01-01T13:00:00.000Z',
    createdAt: '2026-01-01T10:00:00.000Z',
    updatedAt: '2026-01-01T10:00:00.000Z',
    ...overrides,
  }
}

function run(overrides: Partial<ScheduledTaskRun> = {}): ScheduledTaskRun {
  return {
    id: 'run-a',
    taskId: 'task-a',
    workspaceId: 'workspace-a',
    model: 'test-model',
    permissionMode: 'prompt',
    trigger: 'scheduled',
    scheduledFor: '2026-01-01T12:00:00.000Z',
    status: 'completed',
    createdAt: '2026-01-01T12:00:00.000Z',
    finishedAt: '2026-01-01T12:01:00.000Z',
    ...overrides,
  }
}

function setup(options: {
  data?: Partial<ScheduledTaskStoreData>
  launcher?: (task: ScheduledTask, run: ScheduledTaskRun) => Promise<void>
  busyChecker?: (workspaceId: string) => boolean | Promise<boolean>
} = {}) {
  const clock = new FakeClock()
  const store = new FakeStore(options.data)
  const pending = deferred()
  const launcher = vi.fn(options.launcher ?? (() => pending.promise))
  let sequence = 0
  const service = new ScheduledTaskService({
    store,
    clock,
    launcher,
    busyChecker: options.busyChecker,
    randomId: () => `id-${String(++sequence).padStart(4, '0')}`,
  })
  return { service, store, clock, launcher, pending }
}

async function flush(): Promise<void> {
  for (let index = 0; index < 12; index += 1) await Promise.resolve()
}

describe('ScheduledTaskService CRUD and validation', () => {
  it('creates local schedules and computes a strictly future next run', async () => {
    const { service, store } = setup()
    const created = await service.create(input({
      schedule: { kind: 'daily', time: '12:00' },
      reasoningEffort: undefined,
    }))
    expect(created.nextRunAt).toBe(localIso('2026-01-02T12:00:00'))
    expect(created.enabled).toBe(true)
    expect(created.reasoningEffort).toBeUndefined()
    expect(store.data.scheduledTasks).toEqual([created])
    expect(store.saves).toHaveLength(1)
  })

  it('updates execution fields and re-anchors changed schedules', async () => {
    const { service } = setup()
    const created = await service.create(input())
    const updated = await service.update(created.id, {
      name: 'Renamed',
      model: 'new-model',
      schedule: { kind: 'weekly', dayOfWeek: 0, time: '09:00' },
    })
    expect(updated.name).toBe('Renamed')
    expect(updated.model).toBe('new-model')
    expect(updated.nextRunAt).toBe(localIso('2026-01-04T09:00:00'))
    expect(updated.prompt).toBe(created.prompt)
    expect(updated.reasoningEffort).toBe('high')
  })

  it('enables, disables, and deletes tasks with their terminal history', async () => {
    const { service, store } = setup({ data: { scheduledRuns: [run()] } })
    const created = await service.create(input({ enabled: false }))
    expect((await service.setEnabled(created.id, true)).enabled).toBe(true)
    expect((await service.setEnabled(created.id, false)).enabled).toBe(false)
    store.data.scheduledRuns.push(run({ taskId: created.id }))
    await service.delete(created.id)
    expect(store.data.scheduledTasks).toEqual([])
    expect(store.data.scheduledRuns).toEqual([run()])
  })

  it('rejects invalid input and never falls back to a global workspace', async () => {
    const { service, launcher } = setup()
    await expect(service.create(input({ workspaceId: 'missing' }))).rejects.toThrow('workspace does not exist')
    await expect(service.create(input({ workspaceId: '' }))).rejects.toThrow('workspace does not exist')
    await expect(service.create(input({ name: ' ' }))).rejects.toThrow('required')
    await expect(service.create(input({ schedule: { kind: 'daily', time: '25:00' } }))).rejects.toThrow('HH:mm')
    await expect(service.create(input({ permissionMode: 'always' as never }))).rejects.toThrow('not supported')
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listTasks()).toEqual([])
  })

  it('normalizes malformed persisted tasks to disabled with lastError', async () => {
    const malformed = { ...task(), schedule: { kind: 'daily', time: '99:99' } }
    const missingSchedule = { ...task({ id: 'task-b' }), schedule: undefined }
    const { service, store } = setup({
      data: { scheduledTasks: [malformed, missingSchedule] as unknown as ScheduledTask[] },
    })
    expect(service.listTasks().every((item) => !item.enabled && item.lastError)).toBe(true)
    await service.reconcile()
    expect(store.saves.length).toBeGreaterThan(0)
  })
})

describe('run launching and snapshots', () => {
  it('persists a queued run before launching and freezes the execution snapshot', async () => {
    let observedSaveCount = 0
    let launchedTask: Readonly<ScheduledTask> | undefined
    let launchedRun: ScheduledTaskRun | undefined
    const pending = deferred()
    const { service, store } = setup({
      launcher: async (launchedTaskArgument, launchedRunArgument) => {
        observedSaveCount = store.saves.length
        launchedTask = launchedTaskArgument
        launchedRun = launchedRunArgument
        await pending.promise
      },
    })
    const created = await service.create(input())
    const manual = await service.runNow(created.id)
    expect(observedSaveCount).toBeGreaterThan(0)
    expect(store.saves[1].scheduledRuns?.[0].status).toBe('queued')
    expect(manual.status).toBe('running')
    expect(launchedTask?.prompt).toBe(created.prompt)
    expect(Object.isFrozen(launchedTask)).toBe(true)
    expect(Object.isFrozen(launchedTask?.schedule)).toBe(true)
    expect((launchedRun as ScheduledTaskRunSnapshot).taskSnapshot.prompt).toBe(created.prompt)
    await expect(service.update(created.id, { prompt: 'Changed' })).rejects.toThrow('active run')
    await expect(service.delete(created.id)).rejects.toThrow('active run')
    pending.resolve()
    await flush()
    const completed = await service.settleConversation('unknown')
    expect(completed).toBeUndefined()
    expect(service.listRuns(created.id)[0].status).toBe('completed')
    const updated = await service.update(created.id, { prompt: 'Changed' })
    expect(updated.prompt).toBe('Changed')
    expect((service.listRuns(created.id)[0] as ScheduledTaskRunSnapshot).taskSnapshot.prompt).toBe(created.prompt)
  })

  it('rejects overlapping manual runs globally and per task', async () => {
    const { service, store, launcher, pending } = setup()
    const first = task()
    const second = task({ id: 'task-b' })
    store.data.scheduledTasks = [first, second]
    const results = await Promise.allSettled([service.runNow(first.id), service.runNow(first.id), service.runNow(second.id)])
    expect(results.map((result) => result.status)).toEqual(['fulfilled', 'rejected', 'rejected'])
    expect(launcher).toHaveBeenCalledTimes(1)
    expect(service.listRuns()).toHaveLength(1)
    pending.resolve()
    await flush()
    await service.runNow(second.id)
    expect(launcher).toHaveBeenCalledTimes(2)
  })

  it('rejects a manual run while its workspace is busy', async () => {
    const busyChecker = vi.fn(() => true)
    const { service, store, launcher } = setup({ busyChecker })
    store.data.scheduledTasks = [task()]

    await expect(service.runNow('task-a')).rejects.toThrow('Workspace is busy')
    expect(busyChecker).toHaveBeenCalledWith('workspace-a')
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listRuns()).toEqual([])
  })

  it('settles launcher failures, releases the global slot, and records lastError', async () => {
    const launcher = vi.fn()
      .mockRejectedValueOnce(new Error('launch failed'))
      .mockResolvedValueOnce(undefined)
    const { service, store } = setup({ launcher })
    store.data.scheduledTasks = [task()]
    await service.runNow('task-a')
    await flush()
    expect(service.listRuns()[0]).toMatchObject({ status: 'failed', error: 'launch failed' })
    expect(service.listTasks()[0].lastError).toBe('launch failed')
    await service.runNow('task-a')
    await flush()
    expect(service.listRuns()[1].status).toBe('completed')
    expect(service.listTasks()[0].lastError).toBeUndefined()
  })

  it('skips deny-mode runs without calling the launcher', async () => {
    const { service, store, launcher } = setup()
    store.data.scheduledTasks = [task({ permissionMode: 'deny' })]
    const skipped = await service.runNow('task-a')
    expect(skipped).toMatchObject({ status: 'skipped', approvalOutcome: 'denied' })
    expect(launcher).not.toHaveBeenCalled()
  })

  it('cancels active runs and is idempotent for terminal runs', async () => {
    const { service, store, pending } = setup()
    store.data.scheduledTasks = [task()]
    const started = await service.runNow('task-a')
    const cancelled = await service.cancelRun(started.id)
    expect(cancelled.status).toBe('interrupted')
    expect(await service.cancelRun(started.id)).toEqual(cancelled)
    await service.runNow('task-a')
    pending.resolve()
    await flush()
  })
})

describe('tick scheduling and catch-up', () => {
  it('launches an exactly due slot once and prevents duplicate ticks while active', async () => {
    const { service, store, clock, launcher, pending } = setup()
    store.data.scheduledTasks = [task({ nextRunAt: clock.now().toISOString() })]
    await service.tick()
    await service.tick()
    expect(launcher).toHaveBeenCalledTimes(1)
    expect(service.listRuns()).toHaveLength(1)
    expect(service.listRuns()[0]).toMatchObject({
      trigger: 'scheduled',
      scheduledFor: '2026-01-01T12:00:00.000Z',
      missedCount: 1,
      status: 'running',
    })
    expect(service.listTasks()[0].nextRunAt).toBe('2026-01-01T13:00:00.000Z')
    pending.resolve()
    await flush()
    await service.tick()
    expect(launcher).toHaveBeenCalledTimes(1)
  })

  it('coalesces recent misses into one catch-up run using the latest slot', async () => {
    const { service, store, clock, launcher, pending } = setup()
    store.data.scheduledTasks = [task()]
    clock.advance(5 * 60 * 60 * 1000 + 5 * 60 * 1000)
    await service.tick()
    expect(launcher).toHaveBeenCalledTimes(1)
    expect(service.listRuns()).toHaveLength(1)
    expect(service.listRuns()[0]).toMatchObject({
      trigger: 'catch_up',
      scheduledFor: '2026-01-01T17:00:00.000Z',
      missedCount: 5,
    })
    pending.resolve()
    await flush()
  })

  it('creates one skipped audit when every missed slot is older than 24 hours', async () => {
    const { service, store, clock, launcher } = setup()
    store.data.scheduledTasks = [task({
      schedule: { kind: 'weekly', dayOfWeek: 0, time: '09:00' },
      nextRunAt: localIso('2025-12-28T09:00:00'),
    })]
    clock.advance(8 * 24 * 60 * 60 * 1000)
    await service.tick()
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listRuns()).toHaveLength(1)
    expect(service.listRuns()[0]).toMatchObject({
      status: 'skipped',
      scheduledFor: localIso('2025-12-28T09:00:00'),
      missedCount: 2,
    })
    await service.tick()
    expect(service.listRuns()).toHaveLength(1)
  })

  it('does not launch a duplicate slot even if the persisted cursor is stale', async () => {
    const { service, store, clock, launcher } = setup({
      data: { scheduledRuns: [run({ scheduledFor: '2026-01-01T17:00:00.000Z' })] },
    })
    store.data.scheduledTasks = [task()]
    clock.advance(5 * 60 * 60 * 1000 + 5 * 60 * 1000)
    await service.tick()
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listRuns()).toHaveLength(1)
    expect(service.listTasks()[0].nextRunAt).toBe('2026-01-01T18:00:00.000Z')
  })

  it('skips a due slot when the workspace is busy and advances the cursor', async () => {
    const busyChecker = vi.fn(() => true)
    const { service, store, clock, launcher } = setup({ busyChecker })
    store.data.scheduledTasks = [task({ nextRunAt: clock.now().toISOString() })]
    await service.tick()
    expect(busyChecker).toHaveBeenCalledWith('workspace-a')
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listRuns()[0]).toMatchObject({ status: 'skipped', error: 'Workspace is busy; the due slot was skipped.' })
    expect(service.listTasks()[0].nextRunAt).toBe('2026-01-01T13:00:00.000Z')
  })

  it('does not launch loaded tasks whose workspace disappeared', async () => {
    const { service, store, clock, launcher } = setup({
      data: { workspaces: [] },
      busyChecker: () => false,
    })
    store.data.scheduledTasks = [task({ nextRunAt: clock.now().toISOString() })]
    await service.tick()
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listRuns()[0]).toMatchObject({ status: 'skipped', error: 'Scheduled task workspace does not exist.' })
  })

  it('ignores disabled tasks', async () => {
    const { service, store, clock, launcher } = setup()
    store.data.scheduledTasks = [task({ enabled: false, nextRunAt: clock.now().toISOString() })]
    await service.tick()
    expect(launcher).not.toHaveBeenCalled()
    expect(service.listRuns()).toEqual([])
    expect(store.saves).toEqual([])
  })
})

describe('restart recovery and retention', () => {
  it('interrupts all stale queued, running, and approval-waiting runs', async () => {
    const stale = [
      run({ id: 'queued', status: 'queued', finishedAt: undefined }),
      run({ id: 'running', status: 'running', finishedAt: undefined }),
      run({ id: 'waiting', status: 'waiting_approval', finishedAt: undefined }),
    ]
    const { service, store } = setup({ data: { scheduledRuns: stale } })
    await service.reconcile()
    expect(service.listRuns().map((item) => item.status)).toEqual(['interrupted', 'interrupted', 'interrupted'])
    expect(service.listRuns().every((item) => item.error?.includes('restart'))).toBe(true)
    expect(store.saves.length).toBeGreaterThan(0)
  })

  it('retains the latest 30 terminal runs per task and never prunes active runs', async () => {
    const terminal = Array.from({ length: 35 }, (_, index) => run({
      id: `old-${String(index).padStart(2, '0')}`,
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, index)).toISOString(),
      finishedAt: new Date(Date.UTC(2026, 0, 1, 0, index)).toISOString(),
    }))
    const otherTask = Array.from({ length: 31 }, (_, index) => run({
      id: `other-${String(index).padStart(2, '0')}`,
      taskId: 'task-b',
      createdAt: new Date(Date.UTC(2026, 0, 1, 1, index)).toISOString(),
      finishedAt: new Date(Date.UTC(2026, 0, 1, 1, index)).toISOString(),
    }))
    const active = run({ id: 'active', status: 'running', finishedAt: undefined })
    const { service } = setup({ data: { scheduledRuns: [...terminal, ...otherTask, active] } })
    await service.reconcile()
    // Once reconciled it is terminal, so normal retention still applies.
    const retained = service.listRuns('task-a')
    expect(retained).toHaveLength(30)
    expect(retained.some((item) => item.id === 'active')).toBe(true)
    expect(retained.some((item) => item.id === 'old-00')).toBe(false)
    expect(retained.some((item) => item.id === 'old-34')).toBe(true)
    expect(service.listRuns('task-b')).toHaveLength(30)
  })
  it('pins active runs while pruning older terminal history', async () => {
    const terminal = Array.from({ length: 35 }, (_, index) => run({
      id: `history-${String(index).padStart(2, '0')}`,
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, index)).toISOString(),
      finishedAt: new Date(Date.UTC(2026, 0, 1, 0, index)).toISOString(),
    }))
    const active = run({ id: 'still-active', status: 'queued', finishedAt: undefined })
    const { service } = setup({ data: { scheduledRuns: [...terminal, active] } })
    await service.create(input())
    expect(service.listRuns('task-a')).toHaveLength(31)
    expect(service.listRuns('task-a').some((item) => item.id === 'still-active')).toBe(true)
  })
})

describe('approval lifecycle', () => {
  it.each(['prompt', 'auto'] as const)('times out scheduled %s approvals after 120 seconds', async (permissionMode) => {
    const onApprovalRequired = vi.fn()
    const { store, clock, pending } = setup()
    store.data.scheduledTasks = [task({ permissionMode, nextRunAt: clock.now().toISOString() })]
    let approvalSequence = 0
    const serviceWithCallback = new ScheduledTaskService({
      store,
      clock,
      launcher: () => pending.promise,
      callbacks: { onApprovalRequired },
      randomId: () => `approval-${++approvalSequence}`,
    })
    await serviceWithCallback.tick()
    const started = serviceWithCallback.listRuns()[0]
    const waiting = await serviceWithCallback.noteApproval({ id: 'approval-ui', scheduledRunId: started.id })
    expect(waiting.status).toBe('waiting_approval')
    expect(onApprovalRequired).toHaveBeenCalledTimes(1)
    clock.advance(SCHEDULE_APPROVAL_TIMEOUT_MS - 1)
    await flush()
    expect(serviceWithCallback.listRuns()[0].status).toBe('waiting_approval')
    clock.advance(1)
    await flush()
    expect(serviceWithCallback.listRuns()[0]).toMatchObject({
      status: 'failed',
      approvalOutcome: 'timed_out',
      finishedAt: '2026-01-01T12:02:00.000Z',
    })
    pending.resolve()
  })

  it('clears approval timers by approval id and preserves the user decision', async () => {
    const { service, store, clock, pending } = setup()
    store.data.scheduledTasks = [task({ nextRunAt: clock.now().toISOString() })]
    await service.tick()
    const started = service.listRuns()[0]
    await service.noteApproval({ id: 'approval-ui', scheduledRunId: started.id })
    await service.clearApproval('approval-ui', 'allowed_once')
    clock.advance(SCHEDULE_APPROVAL_TIMEOUT_MS * 2)
    await flush()
    expect(service.listRuns()[0].status).toBe('waiting_approval')
    const settled = await service.settle(started.id, { status: 'completed', summary: 'Done' })
    expect(settled).toMatchObject({ status: 'completed', approvalOutcome: 'allowed_once', summary: 'Done' })
    pending.resolve()
  })

  it('rejects approval handling for manual, plan, and deny runs', async () => {
    const { service, store, pending } = setup()
    store.data.scheduledTasks = [task({ permissionMode: 'plan' })]
    const started = await service.runNow('task-a')
    await expect(service.noteApproval(started.id)).rejects.toThrow('does not use scheduled approval')
    await service.cancelRun(started.id)
    store.data.scheduledTasks[0].permissionMode = 'prompt'
    const manual = await service.runNow('task-a')
    await expect(service.noteApproval(manual.id)).rejects.toThrow('does not use scheduled approval')
    await service.cancelRun(manual.id)
    store.data.scheduledTasks[0].permissionMode = 'deny'
    const denied = await service.runNow('task-a')
    await expect(service.noteApproval(denied.id)).rejects.toThrow('does not use scheduled approval')
    pending.resolve()
  })
})

describe('conversation settlement and timer lifecycle', () => {
  it('settles the linked scheduled conversation from its terminal assistant message', async () => {
    const { service, store, pending } = setup()
    store.data.scheduledTasks = [task()]
    const started = await service.runNow('task-a')
    store.data.conversations = [{
      id: 'conversation-a',
      scheduledRunId: started.id,
      messages: [{ role: 'assistant', text: 'Report ready', status: 'completed' }],
    }]
    const settled = await service.settleConversation('conversation-a')
    expect(settled).toMatchObject({ status: 'completed', summary: 'Report ready' })
    pending.resolve()
    await flush()
  })

  it('leaves runs active when a conversation is still streaming', async () => {
    const { service, store, pending } = setup()
    store.data.scheduledTasks = [task()]
    const started = await service.runNow('task-a')
    store.data.conversations = [{
      id: 'conversation-a',
      scheduledRunId: started.id,
      messages: [{ role: 'assistant', text: 'Working', status: 'streaming' }],
    }]
    expect((await service.settleConversation('conversation-a'))?.status).toBe('running')
    expect(service.listRuns()[0].conversationId).toBe('conversation-a')
    await service.cancelRun(started.id)
    pending.resolve()
  })

  it('polls every 15 seconds, starts idempotently, and stops cleanly', async () => {
    const { service, store, clock, launcher, pending } = setup()
    store.data.scheduledTasks = [task({ nextRunAt: clock.now().toISOString() })]
    await service.start()
    await service.start()
    expect(clock.timerCount).toBe(1)
    clock.advance(SCHEDULE_POLL_INTERVAL_MS)
    await flush()
    expect(launcher).toHaveBeenCalledTimes(1)
    expect(clock.timerCount).toBe(1)
    await service.stop()
    expect(clock.timerCount).toBe(0)
    clock.advance(SCHEDULE_POLL_INTERVAL_MS * 2)
    await flush()
    expect(launcher).toHaveBeenCalledTimes(1)
    pending.resolve()
    await flush()
  })
})
