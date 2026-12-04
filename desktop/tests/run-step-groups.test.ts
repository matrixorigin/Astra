import { describe, expect, it } from 'vitest'
import type { RunStep } from '../src/shared/types'
import { groupConsecutiveToolSteps } from '../src/renderer/run-step-groups'

function step(id: string, kind: RunStep['kind']): RunStep {
  return { id, kind, title: id, status: 'completed', startedAt: '2026-11-28T00:00:00.000Z' }
}

describe('groupConsecutiveToolSteps', () => {
  it('collapses only contiguous runs of two or more tool steps', () => {
    const entries = groupConsecutiveToolSteps([
      step('read-1', 'read'),
      step('read-2', 'search'),
      step('thinking', 'thinking'),
      step('single', 'command'),
      step('subagent', 'subagent'),
      step('edit-1', 'edit'),
      step('edit-2', 'tool'),
      step('edit-3', 'web'),
    ])

    expect(entries.map((entry) => entry.type)).toEqual(['group', 'step', 'step', 'step', 'group'])
    expect(entries[0]).toMatchObject({ type: 'group', id: 'read-1' })
    expect(entries[0].type === 'group' && entries[0].steps.map((item) => item.id)).toEqual(['read-1', 'read-2'])
    expect(entries[4].type === 'group' && entries[4].steps.map((item) => item.id)).toEqual(['edit-1', 'edit-2', 'edit-3'])
  })

  it('preserves empty and single-step lists', () => {
    expect(groupConsecutiveToolSteps([])).toEqual([])
    expect(groupConsecutiveToolSteps([step('only', 'tool')])).toEqual([{ type: 'step', step: step('only', 'tool') }])
  })
})
