import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { execFile } from 'node:child_process'
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { captureWorkspaceTree, createWorkspaceChangeSet, readWorkspaceChangeSetPatch, undoWorkspaceChangeSet } from '../src/main/change-set'

const execute = promisify(execFile)
const git = (cwd: string, args: string[]) => execute('git', ['-C', cwd, ...args])

async function exists(filePath: string): Promise<boolean> {
  return access(filePath).then(() => true).catch(() => false)
}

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

  it('captures only task changes and restores the baseline without touching earlier edits', async () => {
    await writeFile(path.join(repo, 'preexisting.txt'), 'user before task\n')
    const baseline = await captureWorkspaceTree(repo)
    expect(baseline).not.toBeNull()

    await writeFile(path.join(repo, 'tracked.txt'), 'base\nmodel change\n')
    await writeFile(path.join(repo, 'new.txt'), 'new file\n')
    await rm(path.join(repo, 'delete.txt'))
    await git(repo, ['add', '-A'])
    const changeSet = await createWorkspaceChangeSet('workspace', 'message', repo, baseline!)

    expect(changeSet).not.toBeNull()
    expect(changeSet!.fileCount).toBe(3)
    expect(changeSet!.additions).toBeGreaterThan(0)
    expect(changeSet!.deletions).toBeGreaterThan(0)
    expect(changeSet!.files.find((file) => file.path === 'tracked.txt')?.status).toBe('modified')
    expect(changeSet!.files.find((file) => file.path === 'new.txt')?.status).toBe('added')
    expect(changeSet!.files.find((file) => file.path === 'delete.txt')?.status).toBe('deleted')
    expect(await readWorkspaceChangeSetPatch(changeSet!)).toContain('model change')

    await undoWorkspaceChangeSet(repo, changeSet!)
    expect(await readFile(path.join(repo, 'tracked.txt'), 'utf8')).toBe('base\n')
    expect(await readFile(path.join(repo, 'delete.txt'), 'utf8')).toBe('delete me\n')
    expect(await readFile(path.join(repo, 'preexisting.txt'), 'utf8')).toBe('user before task\n')
    expect(await exists(path.join(repo, 'new.txt'))).toBe(false)
    expect((await git(repo, ['diff', '--cached'])).stdout.trim()).toBe('')
  })

  it('refuses to undo when files changed again after the task completed', async () => {
    const baseline = await captureWorkspaceTree(repo)
    await writeFile(path.join(repo, 'tracked.txt'), 'task change\n')
    const changeSet = await createWorkspaceChangeSet('workspace', 'message', repo, baseline!)
    await writeFile(path.join(repo, 'tracked.txt'), 'newer user change\n')

    await expect(undoWorkspaceChangeSet(repo, changeSet!)).rejects.toThrow('又有新改动')
    expect(await readFile(path.join(repo, 'tracked.txt'), 'utf8')).toBe('newer user change\n')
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
    await undoWorkspaceChangeSet(workspace, changeSet!)
    expect(await readFile(path.join(workspace, 'file.txt'), 'utf8')).toBe('before\n')
  })

  it('preserves staged changes outside a subdirectory workspace when undoing', async () => {
    const workspace = path.join(repo, 'packages', 'app')
    await mkdir(workspace, { recursive: true })
    await writeFile(path.join(workspace, 'file.txt'), 'before\n')
    await writeFile(path.join(repo, 'outside.txt'), 'outside\n')
    await git(repo, ['add', '.'])
    await git(repo, ['commit', '--quiet', '-m', 'Add app and outside file'])
    const baseline = await captureWorkspaceTree(workspace)
    await writeFile(path.join(workspace, 'file.txt'), 'task change\n')
    await git(repo, ['add', 'packages/app/file.txt'])
    const changeSet = await createWorkspaceChangeSet('workspace', 'message', workspace, baseline!)
    await writeFile(path.join(repo, 'outside.txt'), 'staged outside during task\n')
    await git(repo, ['add', 'outside.txt'])

    await undoWorkspaceChangeSet(workspace, changeSet!)

    expect(await readFile(path.join(workspace, 'file.txt'), 'utf8')).toBe('before\n')
    expect((await git(repo, ['show', ':outside.txt'])).stdout).toBe('staged outside during task\n')
    expect((await git(repo, ['diff', '--cached', '--', 'packages/app'])).stdout.trim()).toBe('')
  })

  it('returns no change set for non-Git directories', async () => {
    const plain = path.join(root, 'plain')
    await mkdir(plain)
    expect(await captureWorkspaceTree(plain)).toBeNull()
  })
})
