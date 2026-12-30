import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { execFile } from 'node:child_process'
import { createHash } from 'node:crypto'
import { lstat, mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { codexWorkspaceRoot, isCodexWorkspacePath, prepareCodexWorkspace } from '../src/main/codex-workspace'

const execute = promisify(execFile)
const git = (directory: string, ...args: string[]) => execute('git', ['--no-optional-locks', '-C', directory, ...args]).then(({ stdout }) => stdout)

describe('prepareCodexWorkspace', () => {
  let root = ''
  let source = ''
  let codexHome = ''

  beforeEach(async () => {
    root = await realpath(await mkdtemp(path.join(os.tmpdir(), 'astra-codex-workspace-')))
    state.userData = path.join(root, 'app')
    codexHome = path.join(root, 'codex')
    source = path.join(root, 'project')
    await mkdir(state.userData)
    await mkdir(codexHome)
    await mkdir(source)
    vi.stubEnv('CODEX_HOME', codexHome)
  })

  afterEach(async () => {
    vi.unstubAllEnvs()
    await rm(root, { recursive: true, force: true })
  })

  async function initRepository(directory: string) {
    await mkdir(path.join(directory, 'packages', 'app'), { recursive: true })
    await writeFile(path.join(directory, 'packages', 'app', 'tracked.txt'), 'committed\n')
    await writeFile(path.join(directory, 'delete.txt'), 'committed\n')
    await writeFile(path.join(directory, '.gitignore'), '*.local\n')
    await git(directory, 'init', '--quiet')
    await git(directory, 'add', '.')
    await git(directory, '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', 'commit', '--quiet', '-m', 'Initial')
  }

  it.each(['files', 'git', 'git without commits'])('reuses a %s directory and leaves its files and metadata alone', async (kind) => {
    if (kind === 'git') await initRepository(source)
    if (kind === 'git without commits') await git(source, 'init', '--quiet')
    await mkdir(path.join(source, 'node_modules'))
    await writeFile(path.join(source, 'node_modules', 'generated.txt'), 'stays in the original project\n')
    await writeFile(path.join(source, 'untracked.md'), 'original work\n')
    const options = { path: source, sourcePath: source, available: true, mode: 'local' }
    expect(await prepareCodexWorkspace(source)).toEqual(options)
    expect(await prepareCodexWorkspace(source, false)).toEqual(options)
    await expect(lstat(codexWorkspaceRoot())).rejects.toMatchObject({ code: 'ENOENT' })
    expect(await readFile(path.join(source, 'untracked.md'), 'utf8')).toBe('original work\n')
    if (kind === 'git') expect((await git(source, 'worktree', 'list', '--porcelain')).match(/^worktree /gm)).toHaveLength(1)
  })

  it('keeps the source commit, staged changes, working changes and unignored outputs in one independent worktree', async () => {
    await initRepository(source)
    const originalWorktree = path.join(codexHome, 'worktrees', 'task', 'repo')
    await mkdir(path.dirname(originalWorktree), { recursive: true })
    await git(source, 'worktree', 'add', '--quiet', '--detach', originalWorktree)
    const nested = path.join(originalWorktree, 'packages', 'app')
    const tracked = path.join(nested, 'tracked.txt')
    await writeFile(tracked, 'staged version\n')
    await git(originalWorktree, 'add', 'packages/app/tracked.txt')
    await writeFile(tracked, 'working version\n')
    await rm(path.join(originalWorktree, 'delete.txt'))
    await writeFile(path.join(nested, '报\n告.md'), 'keep result\n')
    await writeFile(path.join(nested, 'ignored.local'), 'leave ignored file\n')
    await mkdir(path.join(originalWorktree, '.runtime'))
    await writeFile(path.join(originalWorktree, '.runtime', 'run.db'), 'leave runtime artifacts\n')
    await symlink('tracked.txt', path.join(nested, 'internal'))
    await symlink(path.join(source, 'delete.txt'), path.join(nested, 'external'))
    const gitDirectory = (await git(originalWorktree, 'rev-parse', '--absolute-git-dir')).trim()
    const originalIndex = await readFile(path.join(gitDirectory, 'index'))

    expect(await prepareCodexWorkspace(nested, false)).toMatchObject({ mode: 'history', available: false })
    await expect(lstat(codexWorkspaceRoot())).rejects.toMatchObject({ code: 'ENOENT' })
    const emptySubdirectory = path.join(originalWorktree, 'empty')
    await mkdir(emptySubdirectory)
    const [first, second, empty] = await Promise.all([
      prepareCodexWorkspace(nested), prepareCodexWorkspace(originalWorktree), prepareCodexWorkspace(emptySubdirectory),
    ])
    expect(first).toMatchObject({ mode: 'worktree', available: true, sourcePath: nested })
    expect(isCodexWorkspacePath(first.path)).toBe(true)
    expect(first.path.endsWith('/repository/packages/app')).toBe(true)
    const repository = path.resolve(first.path, '../..')
    expect(second.path).toBe(repository)
    expect(empty.path).toBe(path.join(repository, 'empty'))
    expect((await git(source, 'worktree', 'list', '--porcelain')).match(/^worktree /gm)).toHaveLength(3)
    expect((await lstat(path.join(repository, '.git'))).isFile()).toBe(true)
    expect(await git(repository, 'rev-parse', 'HEAD')).toBe(await git(originalWorktree, 'rev-parse', 'HEAD'))
    expect(await git(repository, 'rev-parse', '--path-format=absolute', '--git-common-dir')).toBe(await git(source, 'rev-parse', '--path-format=absolute', '--git-common-dir'))
    expect(await git(repository, 'show', ':packages/app/tracked.txt')).toBe('staged version\n')
    expect(await readFile(path.join(first.path, 'tracked.txt'), 'utf8')).toBe('working version\n')
    expect(await readFile(path.join(first.path, '报\n告.md'), 'utf8')).toBe('keep result\n')
    expect(await readFile(path.join(first.path, 'internal'), 'utf8')).toBe('working version\n')
    for (const file of ['delete.txt', '.runtime', 'packages/app/ignored.local', 'packages/app/external']) {
      await expect(lstat(path.join(repository, file))).rejects.toMatchObject({ code: 'ENOENT' })
    }

    await writeFile(path.join(first.path, 'tracked.txt'), 'Astra change\n')
    await writeFile(tracked, 'later Codex change\n')
    expect(await prepareCodexWorkspace(nested)).toEqual(first)
    expect(await readFile(path.join(first.path, 'tracked.txt'), 'utf8')).toBe('Astra change\n')
    expect(await readFile(path.join(gitDirectory, 'index'))).toEqual(originalIndex)
    expect(await git(source, 'show', 'HEAD:packages/app/tracked.txt')).toBe('committed\n')

    await git(source, 'worktree', 'remove', '--force', originalWorktree)
    expect(await prepareCodexWorkspace(nested, false)).toEqual(first)
  })

  it('keeps existing legacy files usable without rebuilding or replacing them', async () => {
    const id = createHash('sha256').update(source).digest('hex').slice(0, 20)
    const container = path.join(codexWorkspaceRoot(), id)
    const legacy = path.join(container, 'project')
    await mkdir(legacy, { recursive: true })
    await writeFile(path.join(container, 'import.json'), JSON.stringify({ version: 1, sourcePath: source, projectPath: 'project' }))
    await writeFile(path.join(legacy, 'notes.md'), 'Astra-only work\n')
    await rm(source, { recursive: true })
    expect(await prepareCodexWorkspace(source)).toMatchObject({ path: legacy, mode: 'legacy', available: true })
    expect(await readFile(path.join(legacy, 'notes.md'), 'utf8')).toBe('Astra-only work\n')
  })

  it('preserves history for missing, unsafe and non-Git Codex-managed directories with zero project copies', async () => {
    const managed = path.join(codexHome, 'worktrees', 'task', 'project')
    await mkdir(managed, { recursive: true })
    await writeFile(path.join(managed, 'file.txt'), 'managed work\n')
    for (const directory of [path.join(root, 'missing'), os.tmpdir(), '/', codexHome, managed]) {
      expect(await prepareCodexWorkspace(directory)).toMatchObject({ mode: 'history', available: false })
    }
    await expect(lstat(codexWorkspaceRoot())).rejects.toMatchObject({ code: 'ENOENT' })
    expect(await readFile(path.join(managed, 'file.txt'), 'utf8')).toBe('managed work\n')
  })

  it('does not use a linked repository whose shared Git metadata lives inside Codex home', async () => {
    const protectedRepo = path.join(codexHome, 'source')
    await initRepository(protectedRepo)
    const linked = path.join(root, 'linked')
    await git(protectedRepo, 'worktree', 'add', '--quiet', '--detach', linked)
    const originalList = await git(protectedRepo, 'worktree', 'list', '--porcelain')
    expect(await prepareCodexWorkspace(linked)).toMatchObject({ mode: 'history', available: false })
    expect(await git(protectedRepo, 'worktree', 'list', '--porcelain')).toBe(originalList)
  })
})
