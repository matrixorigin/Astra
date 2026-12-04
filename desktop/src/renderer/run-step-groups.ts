import type { RunStep } from '@shared/types'

const toolKinds = new Set<RunStep['kind']>(['read', 'search', 'command', 'edit', 'web', 'tool'])

export type RunStepEntry =
  | { type: 'step'; step: RunStep }
  | { type: 'group'; id: string; steps: RunStep[] }

export function groupConsecutiveToolSteps(steps: RunStep[]): RunStepEntry[] {
  const entries: RunStepEntry[] = []
  let buffer: RunStep[] = []
  const flush = () => {
    if (buffer.length >= 2) entries.push({ type: 'group', id: buffer[0].id, steps: buffer })
    else for (const step of buffer) entries.push({ type: 'step', step })
    buffer = []
  }
  for (const step of steps) {
    if (toolKinds.has(step.kind)) {
      buffer.push(step)
      continue
    }
    flush()
    entries.push({ type: 'step', step })
  }
  flush()
  return entries
}
