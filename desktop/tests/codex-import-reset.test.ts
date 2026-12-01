import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { resetCodexImportFiles } from '../src/main/codex-import'
import { codexWorkspaceRoot, prepareCodexWorkspace } from '../src/main/codex-workspace'

const execute = promisify(execFile)

describe('Codex import reset', () => {
  let root = ''
  let source = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-codex-reset-'))
    state.userData = path.join(root, 'app')
    source = path.join(root, 'source')
    await mkdir(state.userData, { recursive: true })
    await mkdir(source, { recursive: true })
    vi.stubEnv('CODEX_HOME', path.join(root, 'codex-home'))
  })

  afterEach(async () => {
    vi.unstubAllEnvs()
    await rm(root, { recursive: true, force: true })
  })

  it('unregisters worktrees, removes snapshots and preserves native archives', async () => {
    await writeFile(path.join(source, 'tracked.txt'), 'source\n')
    await execute('git', ['init', '--quiet', source])
    await execute('git', ['-C', source, 'config', 'user.name', 'Test'])
    await execute('git', ['-C', source, 'config', 'user.email', 'test@example.invalid'])
    await execute('git', ['-C', source, 'add', '.'])
    await execute('git', ['-C', source, 'commit', '--quiet', '-m', 'Initial'])
    const linked = path.join(root, 'linked')
    await execute('git', ['-C', source, 'worktree', 'add', '--detach', linked])
    const copy = await prepareCodexWorkspace(linked)
    expect(copy.mode).toBe('worktree')
    await mkdir(path.join(state.userData, 'imports', 'codex', 'conversations'), { recursive: true })
    await writeFile(path.join(state.userData, 'imports', 'codex', 'conversations', 'thread.json'), '{}')
    await writeFile(path.join(state.userData, 'workspace-archive.json'), JSON.stringify({
      workspaces: [{ id: 'imported', path: copy.path, name: 'imported', codexSourcePath: source }, { id: 'native', path: '/Users/test/native', name: 'native' }],
      conversations: [
        { id: 'codex:one', workspaceId: 'imported', source: 'codex', messages: [] },
        { id: 'astra:native', workspaceId: 'native', source: 'astra', messages: [] },
      ],
    }))

    const failures = await resetCodexImportFiles()
    expect(failures).toEqual([])
    expect(await readdir(codexWorkspaceRoot())).toEqual([])
    expect(await readdir(path.join(state.userData, 'imports', 'codex'))).toEqual([])
    const worktrees = (await execute('git', ['-C', source, 'worktree', 'list', '--porcelain'])).stdout
    expect(worktrees).not.toContain(copy.path)
    expect(worktrees).toContain('linked')
    expect(await readFile(path.join(source, 'tracked.txt'), 'utf8')).toBe('source\n')
    const archive = JSON.parse(await readFile(path.join(state.userData, 'workspace-archive.json'), 'utf8'))
    expect(archive.workspaces.map((workspace: { id: string }) => workspace.id)).toEqual(['native'])
    expect(archive.conversations.map((conversation: { id: string }) => conversation.id)).toEqual(['astra:native'])
  })

  it('does not report an unborn repository as a worktree removal failure', async () => {
    await writeFile(path.join(source, 'uncommitted.txt'), 'source\n')
    await execute('git', ['init', '--quiet', source])
    expect(await prepareCodexWorkspace(source)).toMatchObject({ mode: 'local', available: true })
    expect(await resetCodexImportFiles()).toEqual([])
    expect(await readFile(path.join(source, 'uncommitted.txt'), 'utf8')).toBe('source\n')
    await expect(readdir(codexWorkspaceRoot())).rejects.toMatchObject({ code: 'ENOENT' })
  })
})
