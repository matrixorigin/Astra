import { app } from 'electron'
import { execFile } from 'node:child_process'
import { createHash } from 'node:crypto'
import { constants } from 'node:fs'
import { chmod, copyFile, lstat, mkdir, readFile, readdir, readlink, realpath, rename, rm, stat, symlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import type { Workspace } from '@shared/types'

const execute = promisify(execFile)
const GENERATED_DIRECTORIES = new Set([
  'node_modules', '.venv', 'venv', '__pycache__', '.pytest_cache', '.mypy_cache', '.ruff_cache',
  '.cache', '.next', '.nuxt', 'coverage', 'target', 'Pods', 'DerivedData', '.gradle',
  'astra-desktop-worktrees', 'out', 'release', '.runtime', '.tmp', 'qa-results',
  'test-results', 'test-evidence', 'playwright-report', 'retest',
])
const GENERATED_PATHS = ['moi-automation-migration/evidence/', 'production-compat-test/results/']

type WorkspaceMarker = {
  version: 1 | 2 | 3
  sourcePath: string
  projectPath: string
  ready?: boolean
}

type CodexWorkspace = {
  path: string
  sourcePath: string
  available: boolean
  mode: NonNullable<Workspace['codexWorkspaceMode']>
}

export function codexWorkspaceRoot(): string {
  return path.join(app.getPath('userData'), 'workspaces', 'codex')
}

export function isCodexWorkspacePath(workspacePath: string): boolean {
  return isInside(codexWorkspaceRoot(), path.resolve(workspacePath))
}

export function isCodexWorkspace(workspace: Workspace): boolean {
  return Boolean(workspace.codexSourcePath || isCodexWorkspacePath(workspace.path))
}

export function canUseImportedWorkspace(workspace: Workspace): boolean {
  if (workspace.codexWorkspaceMode === 'local') return workspace.path === workspace.codexSourcePath
  return workspace.codexWorkspaceMode !== 'history' && isCodexWorkspacePath(workspace.path)
}

export async function removeAllCodexWorkspaces(): Promise<string[]> {
  const root = codexWorkspaceRoot()
  if (!await hasOwnedWorkspaceRoot() || !(await readEntry(root))?.isDirectory()) return []
  const codexHome = await codexHomePath()
  const failures: string[] = []
  for (const entry of await readdir(root, { withFileTypes: true })) {
    if (!entry.isDirectory() || !/^\.?[a-f0-9]{20}(?:-(?:legacy-)?[a-f0-9-]{36})?$/.test(entry.name)) continue
    const container = path.join(root, entry.name)
    try {
      await removeContainer(container, codexHome)
    } catch (error) {
      failures.push(`${container}: ${error instanceof Error ? error.message : String(error)}`)
    }
  }
  return failures
}

const workspaceImports = new Map<string, Promise<string | null>>()

export async function prepareCodexWorkspace(sourcePath: string, allowCreate = true): Promise<CodexWorkspace> {
  const source = await canonicalPath(path.resolve(sourcePath))
  const codexHome = await codexHomePath()
  const userData = await canonicalPath(app.getPath('userData'))
  const managed = isInside(path.join(codexHome, 'worktrees'), source)
  const history = { path: source, sourcePath: source, available: false, mode: 'history' } as const
  const temporaryRoots = await Promise.all([os.tmpdir(), '/tmp'].map(canonicalPath))
  if (temporaryRoots.includes(source) || source === path.parse(source).root || source === codexHome
    || isInside(codexHome, source) && !managed
    || source === userData || isInside(userData, source)) return history

  try {
    if (!await hasOwnedWorkspaceRoot()) return history
    const legacyContainer = importContainer(source)
    if (await readEntry(legacyContainer)) {
      const marker = await readMarker(path.join(legacyContainer, 'import.json'))
      const project = marker && marker.sourcePath === source && marker.version < 3
        ? await existingProject(legacyContainer, marker.projectPath) : null
      // An old or unrecognized copy may contain files created in Astra.
      return project ? { path: project, sourcePath: source, available: true, mode: 'legacy' } : history
    }

    const sourceExists = await isDirectory(source)
    const git = sourceExists ? await gitWorkspace(source) : null
    if (sourceExists && !managed && !git?.linked) return { path: source, sourcePath: source, available: true, mode: 'local' }

    const prepared = git?.linked && git.common !== codexHome && !isInside(codexHome, git.common)
      ? { originalRoot: git.root, repository: await prepareSourceWorktree(git.root, codexHome, allowCreate) }
      : await findExistingWorktree(source)
    if (!prepared) return history
    const { originalRoot, repository } = prepared
    if (!repository) return history
    const project = path.join(repository, path.relative(originalRoot, source))
    const actualProject = await canonicalPath(project)
    const actualRepository = await realpath(repository)
    if (actualProject !== actualRepository && !isInside(actualRepository, actualProject)) return history
    // The original subdirectory may contain only ignored files.
    if (allowCreate && !await readEntry(project)) await mkdir(project, { recursive: true })
    return await isDirectory(project)
      ? { path: project, sourcePath: source, available: true, mode: 'worktree' }
      : history
  } catch (error) {
    console.warn('Could not prepare Codex workspace:', source, error instanceof Error ? error.message : String(error))
    return history
  }
}

function importContainer(key: string): string {
  const id = createHash('sha256').update(key).digest('hex').slice(0, 20)
  return path.join(codexWorkspaceRoot(), id)
}

function worktreeContainer(originalRoot: string): string {
  return importContainer(`worktree:${originalRoot}`)
}

async function existingProject(container: string, relativePath: string): Promise<string | null> {
  if (!(await readEntry(container))?.isDirectory()) return null
  const project = path.resolve(container, relativePath)
  return isInside(container, project) && isInside(await realpath(container), await canonicalPath(project))
    && await isDirectory(project) ? project : null
}

async function findExistingWorktree(source: string) {
  for (let originalRoot = source; originalRoot !== path.dirname(originalRoot); originalRoot = path.dirname(originalRoot)) {
    const container = worktreeContainer(originalRoot)
    const marker = await readMarker(path.join(container, 'import.json'))
    if (marker?.version !== 3 || marker.sourcePath !== originalRoot || !marker.ready) continue
    const repository = await existingProject(container, 'repository')
    if (repository && (await readEntry(path.join(repository, '.git')))?.isFile()) return { repository, originalRoot }
  }
  return null
}

async function prepareSourceWorktree(source: string, codexHome: string, allowCreate: boolean): Promise<string | null> {
  const container = worktreeContainer(source)
  const active = workspaceImports.get(container)
  if (active) return active
  const result = prepareSourceWorktreeUnlocked(source, container, codexHome, allowCreate).finally(() => {
    if (workspaceImports.get(container) === result) workspaceImports.delete(container)
  })
  if (allowCreate) workspaceImports.set(container, result)
  return result
}

async function prepareSourceWorktreeUnlocked(source: string, container: string, codexHome: string, allowCreate: boolean) {
  const entry = await readEntry(container)
  if (entry && !entry.isDirectory()) return null
  const markerPath = path.join(container, 'import.json')
  const marker = await readMarker(markerPath)
  if (entry && (marker?.sourcePath !== source || marker.version !== 3)) return null
  if (marker?.ready) {
    const repository = await existingProject(container, 'repository')
    return repository && (await readEntry(path.join(repository, '.git')))?.isFile() ? repository : null
  }
  if (!allowCreate) return null

  if (entry) await removeContainer(container, codexHome)
  const repository = path.join(container, 'repository')
  const next: WorkspaceMarker = { version: 3, sourcePath: source, projectPath: 'repository', ready: false }
  await mkdir(path.dirname(container), { recursive: true })
  await mkdir(container)
  try {
    await writeMarker(markerPath, next)
    const commit = await runGit(source, ['rev-parse', '--verify', 'HEAD']).then(({ stdout }) => stdout.trim())
    await runGit(source, ['worktree', 'add', '--quiet', '--no-checkout', '--detach', repository, commit])
    await populateWorktree(source, repository)
    if ((await runGit(source, ['rev-parse', '--verify', 'HEAD'])).stdout.trim() !== commit) {
      throw new Error('来源 worktree 在导入时切换了提交，请重新导入。')
    }
    await writeMarker(markerPath, { ...next, ready: true })
    return repository
  } catch (error) {
    await removeContainer(container, codexHome).catch(() => undefined)
    throw error
  }
}

async function gitWorkspace(directory: string): Promise<{ root: string; common: string; linked: boolean } | null> {
  try {
    const [root, common, gitDir] = await Promise.all(['--show-toplevel', '--git-common-dir', '--git-dir'].map(async (flag) => {
      const { stdout } = await runGit(directory, ['rev-parse', '--path-format=absolute', flag])
      return realpath(stdout.replace(/\n$/, ''))
    }))
    return { root, common, linked: gitDir !== common }
  } catch {
    return null
  }
}

async function populateWorktree(source: string, target: string): Promise<void> {
  const [{ stdout: index }, { stdout: untracked }] = await Promise.all([
    runGit(source, ['ls-files', '--stage', '-z']),
    runGit(source, ['ls-files', '--others', '--exclude-standard', '-z']),
  ])
  // Rebuild the index using the source's object IDs without sharing its index file.
  const updateIndex = runGit(target, ['update-index', '-z', '--index-info'])
  updateIndex.child.stdin?.on('error', () => undefined)
  updateIndex.child.stdin?.end(index)
  await updateIndex

  const tracked = index.split('\0').filter(Boolean).map((entry) => entry.slice(entry.indexOf('\t') + 1))
  const paths = [...new Set([...tracked, ...untracked.split('\0').filter((name) => {
    const parts = name.split('/')
    return !parts.some((part) => GENERATED_DIRECTORIES.has(part)) && !GENERATED_PATHS.some((prefix) => name.startsWith(prefix))
  })])].filter(Boolean)

  // Checkout only Git-selected files. No recursive copy, including for submodules and symlinks.
  for (let offset = 0; offset < paths.length; offset += 32) {
    const results = await Promise.allSettled(paths.slice(offset, offset + 32).map(async (name) => {
      const from = path.join(source, name)
      const to = path.join(target, name)
      if (name.split('/').includes('.git') || !isInside(source, from) || !isInside(target, to)) return
      const parent = path.dirname(from)
      if (await canonicalPath(parent) !== parent) return
      const file = await readEntry(from)
      if (file?.isFile()) {
        await mkdir(path.dirname(to), { recursive: true })
        await copyFile(from, to, constants.COPYFILE_FICLONE | constants.COPYFILE_EXCL)
      } else if (file?.isSymbolicLink()) {
        const link = await readlink(from)
        const lexicalTarget = path.resolve(path.dirname(from), link)
        const actualTarget = await canonicalPath(lexicalTarget)
        if (!path.isAbsolute(link) && isInside(source, lexicalTarget) && isInside(source, actualTarget)) {
          await mkdir(path.dirname(to), { recursive: true })
          await symlink(link, to)
        }
      }
    }))
    const failed = results.find((result) => result.status === 'rejected')
    if (failed) throw failed.reason
  }
}

function runGit(directory: string, args: string[]) {
  return execute('git', ['--no-optional-locks', '-c', `core.hooksPath=${os.devNull}`, '-C', directory, ...args], {
    timeout: 120_000,
    maxBuffer: 64 * 1024 * 1024,
  })
}

async function removeContainer(container: string, codexHome: string): Promise<void> {
  const repository = path.join(container, 'repository')
  if ((await readEntry(repository))?.isDirectory() && (await readEntry(path.join(repository, '.git')))?.isFile()) {
    const git = await gitWorkspace(repository)
    if (git?.linked && git.root === await realpath(repository) && git.common !== codexHome && !isInside(codexHome, git.common)) {
      // Leave a failed registration in place for retry.
      await runGit(repository, ['worktree', 'remove', '--force', git.root])
    }
  }
  await rm(container, { recursive: true, force: true }).catch(async (error) => {
    if (error.code !== 'EACCES' && error.code !== 'EPERM') throw error
    await makeDirectoriesWritable(container)
    await rm(container, { recursive: true, force: true })
  })
}

async function makeDirectoriesWritable(directory: string): Promise<void> {
  if (!(await readEntry(directory))?.isDirectory()) return
  await chmod(directory, (await lstat(directory)).mode | 0o700)
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeDirectoriesWritable(path.join(directory, entry.name))
  }
}

async function hasOwnedWorkspaceRoot(): Promise<boolean> {
  const parent = path.dirname(codexWorkspaceRoot())
  for (const directory of [parent, codexWorkspaceRoot()]) {
    const entry = await readEntry(directory)
    if (entry && !entry.isDirectory()) return false
  }
  return true
}

async function codexHomePath(): Promise<string> {
  return canonicalPath(path.resolve(process.env.CODEX_HOME || path.join(os.homedir(), '.codex')))
}

async function canonicalPath(filePath: string): Promise<string> {
  try {
    return await realpath(filePath)
  } catch {
    const parent = path.dirname(filePath)
    return parent === filePath ? filePath : path.join(await canonicalPath(parent), path.basename(filePath))
  }
}

async function writeMarker(file: string, marker: WorkspaceMarker): Promise<void> {
  const temp = `${file}.tmp`
  await writeFile(temp, `${JSON.stringify(marker, null, 2)}\n`, { encoding: 'utf8', flag: 'wx' })
  await rename(temp, file)
}

async function readMarker(file: string): Promise<WorkspaceMarker | null> {
  try {
    if (!(await readEntry(file))?.isFile()) return null
    const marker = JSON.parse(await readFile(file, 'utf8')) as WorkspaceMarker
    return [1, 2, 3].includes(marker.version) && typeof marker.sourcePath === 'string'
      && typeof marker.projectPath === 'string' ? marker : null
  } catch {
    return null
  }
}

async function readEntry(file: string) {
  return lstat(file).catch((error: NodeJS.ErrnoException) => {
    if (error.code === 'ENOENT' || error.code === 'ENOTDIR') return null
    throw error
  })
}

async function isDirectory(directory: string): Promise<boolean> {
  return stat(directory).then((file) => file.isDirectory(), () => false)
}

function isInside(root: string, target: string): boolean {
  const relative = path.relative(root, target)
  return Boolean(relative) && !relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative)
}
