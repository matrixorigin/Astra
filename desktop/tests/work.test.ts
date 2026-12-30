import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { launchAstraWorkContinue, launchAstraWorkStart, normalizeWorkRecord, parseWorkStartLine, showAstraWork } from '../src/main/work'

const fixture = fileURLToPath(new URL('./fixtures/fake-astra.mjs', import.meta.url))

describe('Astra Work adapter', () => {
  let root = ''
  let statePath = ''
  let previousState = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-work-test-'))
    statePath = path.join(root, 'work-state.json')
    previousState = process.env.ASTRA_FAKE_WORK_STATE || ''
    process.env.ASTRA_FAKE_WORK_STATE = statePath
  })

  afterEach(async () => {
    if (previousState) process.env.ASTRA_FAKE_WORK_STATE = previousState
    else delete process.env.ASTRA_FAKE_WORK_STATE
    await rm(root, { recursive: true, force: true })
  })

  it('parses the incremental Work identity line from stderr', () => {
    expect(parseWorkStartLine('Work work-123 · branch feat/login\r')).toEqual({ workId: 'work-123', branchId: 'feat/login' })
    expect(parseWorkStartLine('Starting work...')).toBeNull()
  })

  it('launches, observes, and continues a durable Work', async () => {
    const started = await launchAstraWorkStart(fixture, root, {
      goal: '完成登录改造',
      doneWhen: ['所有测试通过', '完成窄屏验收'],
    }, 'workspace-1')
    expect(started.record).toMatchObject({
      id: 'work-test-1',
      branchId: 'branch-test-1',
      workspaceId: 'workspace-1',
      goal: '完成登录改造',
      doneWhen: ['所有测试通过', '完成窄屏验收'],
      activity: 'working',
      status: 'unknown',
    })
    await once(started.process, 'exit')

    const observed = await showAstraWork(fixture, root, started.record.id, 'workspace-1', { ...started.record, activity: 'idle' })
    expect(observed.status).toBe('blocked')
    expect(observed.deliveryStatus).toBe('verification_required')
    expect(observed.totalCriteria).toBe(2)
    expect(observed.tasks).toHaveLength(2)
    expect(observed.tasks[1].dependsOn).toEqual(['task-1'])

    const continued = await launchAstraWorkContinue(fixture, root, observed, '补充回归测试')
    expect(continued.record.activity).toBe('working')
    await once(continued.process, 'exit')

    const completed = await showAstraWork(fixture, root, observed.id, 'workspace-1', { ...continued.record, activity: 'idle' })
    expect(completed.status).toBe('ready_for_review')
    expect(completed.satisfiedCriteria).toBe(2)
    expect(completed.tasks.every((task) => task.status === 'completed')).toBe(true)
    expect(JSON.parse(await readFile(statePath, 'utf8')).continued).toBe(true)
  })

  it('normalizes the canonical observation and graph wire shape', () => {
    const record = normalizeWorkRecord({
      work: {
        overview: {
          work_id: 'work-1',
          goal: { goal: '发布新版本' },
          delivery_branch: { branch_id: 'release-1' },
          delivery: { status: 'ready_for_review', required_criterion_count: 1, satisfied_criterion_count: 1 },
        },
      },
      task_graph: {
        entries: [{ item_id: 'task-1', objective: '构建', execution: { status: 'completed' }, delivery: { status: 'delivered' } }],
        dependencies: { entries: [] },
      },
    }, { id: 'work-1', workspaceId: 'workspace-1', activity: 'idle' })
    expect(record).toMatchObject({
      goal: '发布新版本',
      branchId: 'release-1',
      status: 'ready_for_review',
      totalCriteria: 1,
      satisfiedCriteria: 1,
    })
    expect(record.tasks[0]).toMatchObject({ id: 'task-1', title: '构建', status: 'completed' })
  })

  it('reads the real CLI graph page and keeps delivery blockers visible', async () => {
    const graph = JSON.parse(await readFile(fileURLToPath(new URL('../../fixtures/contracts/work_task_graph_v2.json', import.meta.url)), 'utf8'))
    const record = normalizeWorkRecord({
      work: { overview: { work_id: 'work-1', goal: { goal: '发布新版本' }, delivery: { status: 'verification_required' } } },
      task_graph: graph,
    }, { id: 'work-1', workspaceId: 'workspace-1', activity: 'idle' })
    expect(record.tasks).toHaveLength(graph.items.entries.length)
    expect(record.tasks[0]).toMatchObject({ id: 'task-a', title: 'Implement task-a', status: 'completed' })

    const blocked = normalizeWorkRecord({
      work: {},
      task_graph: {
        items: {
          entries: [{ item_id: 'task-blocked', objective: '验证交付', execution: { status: 'completed' }, delivery: { status: 'blocked', summary: '证据不可用' } }],
        },
        dependencies: { entries: [] },
      },
    }, { id: 'work-1', workspaceId: 'workspace-1', activity: 'idle' })
    expect(blocked.tasks[0]).toMatchObject({ id: 'task-blocked', status: 'blocked', detail: '验证交付\n证据不可用' })
  })

  it('preserves the CLI delivery blocker while a local process is working or exits', () => {
    const observation = {
      work: {
        overview: { delivery: { status: 'verification_required' } },
        finding: { fact_code: 'verification_required', cause_code: 'delivery_evidence_missing' },
      },
    }
    const context = { id: 'work-1', workspaceId: 'workspace-1' }
    const running = normalizeWorkRecord(observation, { ...context, activity: 'working' })
    expect(running).toMatchObject({ status: 'blocked', summary: 'delivery_evidence_missing', activity: 'working' })
    const exited = normalizeWorkRecord(observation, {
      ...context, existing: { ...running, activity: 'idle', processNote: 'process exited (1)' },
    })
    expect(exited).toMatchObject({ status: 'blocked', summary: 'delivery_evidence_missing', activity: 'idle', processNote: 'process exited (1)' })
    expect(normalizeWorkRecord({}, { ...context, activity: 'working' }).status).toBe('unknown')
  })
})
