import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { captureWorkspaceTree, createWorkspaceChangeSet, readWorkspaceChangeSetPatch } from '../src/main/change-set'

const execute = promisify(execFile)
const git = (cwd: string, args: string[]) => execute('git', ['-C', cwd, ...args])

describe('workspace change sets', () => {
  let root = ''
  let repo = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-change-set-'))
    state.userData = path.join(root, 'app')
    repo = path.join(root, 'repo')
    await mkdir(state.userData, { recursive: true })
    await mkdir(repo, { recursive: true })
    await execute('git', ['init', '--quiet', repo])
    await git(repo, ['config', 'user.name', 'Test'])
    await git(repo, ['config', 'user.email', 'test@example.invalid'])
    await writeFile(path.join(repo, 'tracked.txt'), 'base\n')
    await writeFile(path.join(repo, 'delete.txt'), 'delete me\n')
    await git(repo, ['add', '.'])
    await git(repo, ['commit', '--quiet', '-m', 'Initial'])
  })

  afterEach(async () => {
    await rm(root, { recursive: true, force: true })
  })

  it('describes all changes in the interval without changing task or independent user files', async () => {
    await writeFile(path.join(repo, 'preexisting.txt'), 'user before task\n')
    const baseline = await captureWorkspaceTree(repo)
    expect(baseline).not.toBeNull()

    await writeFile(path.join(repo, 'tracked.txt'), 'base\nmodel change\n')
    await writeFile(path.join(repo, 'new.txt'), 'new file\n')
    await rm(path.join(repo, 'delete.txt'))
    await git(repo, ['add', '-A'])
    await writeFile(path.join(repo, 'user-note.txt'), 'independent edit during the task\n')
    const changeSet = await createWorkspaceChangeSet('workspace', 'message', repo, baseline!)

    expect(changeSet).not.toBeNull()
    expect(changeSet!.fileCount).toBe(4)
    expect(changeSet!.additions).toBeGreaterThan(0)
    expect(changeSet!.deletions).toBeGreaterThan(0)
    expect(changeSet!.files.find((file) => file.path === 'tracked.txt')?.status).toBe('modified')
    expect(changeSet!.files.find((file) => file.path === 'new.txt')?.status).toBe('added')
    expect(changeSet!.files.find((file) => file.path === 'delete.txt')?.status).toBe('deleted')
    expect(await readWorkspaceChangeSetPatch(changeSet!)).toContain('model change')

    expect(changeSet!.files.map((file) => file.path)).toContain('user-note.txt')
    expect(await readFile(path.join(repo, 'user-note.txt'), 'utf8')).toBe('independent edit during the task\n')
    expect(await readFile(path.join(repo, 'preexisting.txt'), 'utf8')).toBe('user before task\n')
    expect(await readFile(path.join(repo, 'tracked.txt'), 'utf8')).toBe('base\nmodel change\n')
  })

  it('supports workspaces that are repository subdirectories', async () => {
    const workspace = path.join(repo, 'packages', 'app')
    await mkdir(workspace, { recursive: true })
    await writeFile(path.join(workspace, 'file.txt'), 'before\n')
    await git(repo, ['add', '.'])
    await git(repo, ['commit', '--quiet', '-m', 'Add app'])
    const baseline = await captureWorkspaceTree(workspace)
    await writeFile(path.join(workspace, 'file.txt'), 'after\n')
    const changeSet = await createWorkspaceChangeSet('workspace', 'message', workspace, baseline!)

    expect(changeSet?.files.map((file) => file.path)).toEqual(['packages/app/file.txt'])
    expect(await readFile(path.join(workspace, 'file.txt'), 'utf8')).toBe('after\n')
  })

  it('preserves file and line totals when Git patch output exceeds the byte limit', async () => {
    const baseline = (await captureWorkspaceTree(repo))!
    const largeText = `${'x'.repeat(512)}\n`.repeat(22_000)
    await writeFile(path.join(repo, 'huge.txt'), largeText)
    const changes = (await createWorkspaceChangeSet('workspace', 'large-patch', repo, baseline))!
    expect(changes).toMatchObject({
      fileCount: 1, additions: 22_000, deletions: 0, patchPath: '',
      files: [{ path: 'huge.txt', status: 'added', additions: 22_000, deletions: 0 }],
      unavailableReason: expect.stringContaining('超过 10 MB'),
    })
    await expect(readWorkspaceChangeSetPatch(changes)).rejects.toThrow('请在工作区查看文件改动')
  })

  it('allows patches at the read limit and rejects one byte above it', async () => {
    const baseline = (await captureWorkspaceTree(repo))!
    await writeFile(path.join(repo, 'small.txt'), 'change\n')
    const changes = (await createWorkspaceChangeSet('workspace', 'boundary-patch', repo, baseline))!
    const limit = 10 * 1024 * 1024
    await writeFile(changes.patchPath, 'x'.repeat(limit))
    expect((await readWorkspaceChangeSetPatch(changes)).length).toBe(limit)
    await writeFile(changes.patchPath, 'x'.repeat(limit + 1))
    await expect(readWorkspaceChangeSetPatch(changes)).rejects.toThrow('超过 10 MB')
  })

  it('returns no change set for non-Git directories', async () => {
    const plain = path.join(root, 'plain')
    await mkdir(plain)
    expect(await captureWorkspaceTree(plain)).toBeNull()
  })
})
