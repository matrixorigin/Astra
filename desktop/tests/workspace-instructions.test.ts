import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { readWorkspaceInstructions, saveWorkspaceInstructions } from '../src/main/workspace-instructions'
import type { Workspace } from '../src/shared/types'

const temporaryRoots: string[] = []

afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
})

async function workspace(): Promise<Workspace> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'astra-workspace-'))
  temporaryRoots.push(root)
  return { id: 'workspace', path: root, name: 'Workspace', available: true }
}

describe('workspace instructions', () => {
  it('reads a missing instruction file as enabled and empty', async () => {
    const current = await workspace()
    await expect(readWorkspaceInstructions(current)).resolves.toMatchObject({
      path: '.astra/instructions.md',
      exists: false,
      enabled: true,
      content: '',
    })
  })

  it('saves instructions atomically and can disable loading without deleting the file', async () => {
    const current = await workspace()
    await expect(saveWorkspaceInstructions(current, { content: 'Use the repository style.', enabled: true })).resolves.toMatchObject({
      exists: true,
      enabled: true,
      content: 'Use the repository style.',
    })
    const disabled = await saveWorkspaceInstructions(current, { enabled: false })
    expect(disabled).toMatchObject({ enabled: false, content: 'Use the repository style.' })
    await expect(readFile(path.join(current.path, '.astra', 'instructions.md'), 'utf8'))
      .resolves.toBe('Use the repository style.')
  })

  it('rejects invalid instruction state and oversized content', async () => {
    const current = await workspace()
    await expect(saveWorkspaceInstructions(current, { content: 'ok', enabled: 'yes' as unknown as boolean })).rejects.toThrow('工作区指令状态无效。')
    await expect(saveWorkspaceInstructions(current, { content: 'a'.repeat(64_001) })).rejects.toThrow('工作区指令不能超过')
  })
})
