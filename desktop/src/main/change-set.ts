import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { app } from 'electron'
import type { WorkspaceChangeSet, WorkspaceFileChange } from '@shared/types'

const execute = promisify(execFile)
const MAX_PATCH_BYTES = 10 * 1024 * 1024
const MAX_LISTED_FILES = 200

export type WorkspaceTreeSnapshot = {
  repoRoot: string
  workspaceRelative: string
  worktreeTree: string
  indexTree: string | null
  workspaceIndexTree: string | null
}

type GitOptions = { env?: NodeJS.ProcessEnv }

async function git(cwd: string, args: string[], options: GitOptions = {}): Promise<{ stdout: string; stderr: string }> {
  return execute('git', ['-C', cwd, ...args], {
    timeout: 15_000,
    maxBuffer: 10 * 1024 * 1024,
    ...options,
  })
}

function changeSetRoot(): string {
  return path.join(app.getPath('userData'), 'change-sets')
}

function isPathInside(parent: string, candidate: string): boolean {
  const relative = path.relative(parent, candidate)
  return relative === '' || (!relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative))
}

async function workspaceIndexTree(repoRoot: string, workspaceRelative: string, indexTree: string | null): Promise<string | null> {
  if (!indexTree) return null
  if (workspaceRelative === '.') return indexTree
  return git(repoRoot, ['rev-parse', '--verify', `${indexTree}:${workspaceRelative}`])
    .then((result) => result.stdout.trim())
    .catch(() => '')
}

export async function captureWorkspaceTree(workspacePath: string): Promise<WorkspaceTreeSnapshot | null> {
  const resolvedWorkspace = await realpath(workspacePath).catch(() => null)
  if (!resolvedWorkspace) return null
  const repoRoot = (await git(resolvedWorkspace, ['rev-parse', '--show-toplevel']).catch(() => null))?.stdout.trim()
  if (!repoRoot) return null
  const resolvedRepoRoot = await realpath(repoRoot)
  const workspaceRelative = path.relative(resolvedRepoRoot, resolvedWorkspace) || '.'
  const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-change-index-'))
  const indexFile = path.join(temporary, 'index')
  const env = { ...process.env, GIT_INDEX_FILE: indexFile }
  try {
    const hasHead = await git(resolvedRepoRoot, ['rev-parse', '--verify', 'HEAD']).then(() => true).catch(() => false)
    await git(resolvedRepoRoot, ['read-tree', hasHead ? 'HEAD' : '--empty'], { env })
    await git(resolvedWorkspace, ['add', '-A', '--', '.'], { env })
    const worktreeTree = (await git(resolvedRepoRoot, ['write-tree'], { env })).stdout.trim()
    const indexTree = await git(resolvedRepoRoot, ['write-tree']).then((result) => result.stdout.trim()).catch(() => null)
    return { repoRoot: resolvedRepoRoot, workspaceRelative, worktreeTree, indexTree, workspaceIndexTree: await workspaceIndexTree(resolvedRepoRoot, workspaceRelative, indexTree) }
  } finally {
    await rm(temporary, { recursive: true, force: true })
  }
}

function parseNumstat(value: string): Array<{ additions: number; deletions: number }> {
  return value.split(/\r?\n/).filter(Boolean).map((line) => {
    const [additions, deletions] = line.split('\t')
    return {
      additions: additions === '-' ? 0 : Number(additions) || 0,
      deletions: deletions === '-' ? 0 : Number(deletions) || 0,
    }
  })
}

function parseNameStatus(value: string): Array<Omit<WorkspaceFileChange, 'additions' | 'deletions'>> {
  return value.split(/\r?\n/).filter(Boolean).map((line) => {
    const [status, first, second] = line.split('\t')
    if (status.startsWith('R') || status.startsWith('C')) {
      return { status: status.startsWith('R') ? 'renamed' : 'added', path: second || first, previousPath: first }
    }
    return {
      status: status.startsWith('A') ? 'added' : status.startsWith('D') ? 'deleted' : 'modified',
      path: first,
    }
  })
}

export async function createWorkspaceChangeSet(
  workspaceId: string,
  messageId: string,
  workspacePath: string,
  baseline: WorkspaceTreeSnapshot,
): Promise<WorkspaceChangeSet | null> {
  const after = await captureWorkspaceTree(workspacePath)
  if (!after || after.worktreeTree === baseline.worktreeTree) return null
  const pathArgs = ['--', baseline.workspaceRelative]
  const [patchResult, numstat, nameStatus] = await Promise.all([
    git(after.repoRoot, ['diff', '--binary', '--full-index', '--no-ext-diff', '--unified=3', baseline.worktreeTree, after.worktreeTree, ...pathArgs]),
    git(after.repoRoot, ['diff', '--numstat', '-M', baseline.worktreeTree, after.worktreeTree, ...pathArgs]),
    git(after.repoRoot, ['diff', '--name-status', '-M', baseline.worktreeTree, after.worktreeTree, ...pathArgs]),
  ])
  const stats = parseNumstat(numstat.stdout)
  const changes = parseNameStatus(nameStatus.stdout)
  const files: WorkspaceFileChange[] = changes.map((change, index) => ({
    ...change,
    additions: stats[index]?.additions || 0,
    deletions: stats[index]?.deletions || 0,
  }))
  const patch = patchResult.stdout
  const tooLarge = Buffer.byteLength(patch, 'utf8') > MAX_PATCH_BYTES
  const indexUnavailable = baseline.workspaceIndexTree === null || after.workspaceIndexTree === null
  let patchPath = ''
  if (!tooLarge) {
    const root = changeSetRoot()
    await mkdir(root, { recursive: true, mode: 0o700 })
    const safeId = path.basename(messageId).replace(/[^A-Za-z0-9._-]/g, '_')
    patchPath = path.join(root, `${safeId}.patch`)
    await writeFile(patchPath, patch, { encoding: 'utf8', mode: 0o600 })
  }
  return {
    id: messageId,
    messageId,
    workspaceId,
    createdAt: new Date().toISOString(),
    baselineTree: baseline.worktreeTree,
    baselineIndexTree: baseline.indexTree || '',
    baselineWorkspaceIndexTree: baseline.workspaceIndexTree || '',
    afterTree: after.worktreeTree,
    afterIndexTree: after.indexTree || '',
    afterWorkspaceIndexTree: after.workspaceIndexTree || '',
    files: files.slice(0, MAX_LISTED_FILES),
    fileCount: files.length,
    additions: stats.reduce((total, item) => total + item.additions, 0),
    deletions: stats.reduce((total, item) => total + item.deletions, 0),
    patchPath,
    ...(tooLarge ? { unavailableReason: '改动超过 10 MB，无法在应用内审阅或撤销。' } : {}),
    ...(indexUnavailable ? { undoUnavailableReason: 'Git 索引状态异常，无法安全撤销。' } : {}),
  }
}

export async function readWorkspaceChangeSetPatch(changeSet: WorkspaceChangeSet): Promise<string> {
  if (!changeSet.patchPath) throw new Error(changeSet.unavailableReason || '这次任务没有可审阅的 Diff。')
  if (!isPathInside(changeSetRoot(), changeSet.patchPath)) throw new Error('改动记录路径无效。')
  return readFile(changeSet.patchPath, 'utf8')
}

async function workspaceIndexAfterUndo(current: WorkspaceTreeSnapshot, baselineWorkspaceIndexTree: string, afterIndexTree: string): Promise<string> {
  if (current.workspaceRelative === '.') return baselineWorkspaceIndexTree
  const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-change-index-'))
  const env = { ...process.env, GIT_INDEX_FILE: path.join(temporary, 'index') }
  try {
    await git(current.repoRoot, ['read-tree', afterIndexTree], { env })
    await git(current.repoRoot, ['rm', '-r', '--cached', '--ignore-unmatch', '--', current.workspaceRelative], { env })
    if (baselineWorkspaceIndexTree) {
      await git(current.repoRoot, ['read-tree', `--prefix=${current.workspaceRelative}/`, baselineWorkspaceIndexTree], { env })
    }
    return (await git(current.repoRoot, ['write-tree'], { env })).stdout.trim()
  } finally {
    await rm(temporary, { recursive: true, force: true })
  }
}

export async function undoWorkspaceChangeSet(workspacePath: string, changeSet: WorkspaceChangeSet): Promise<void> {
  if (changeSet.undoneAt) throw new Error('这次任务的改动已经撤销。')
  if (changeSet.undoUnavailableReason) throw new Error(changeSet.undoUnavailableReason)
  if (!changeSet.patchPath) throw new Error(changeSet.unavailableReason || '这次任务没有可撤销的 Diff。')
  if (!isPathInside(changeSetRoot(), changeSet.patchPath)) throw new Error('改动记录路径无效。')
  const current = await captureWorkspaceTree(workspacePath)
  if (!current) throw new Error('当前目录不是可用 Git 工作区。')
  if (current.worktreeTree !== changeSet.afterTree || !changeSet.afterIndexTree || !changeSet.baselineIndexTree || changeSet.baselineWorkspaceIndexTree === undefined || changeSet.afterWorkspaceIndexTree === undefined || current.workspaceIndexTree === null || current.workspaceIndexTree !== changeSet.afterWorkspaceIndexTree) {
    throw new Error('任务完成后文件又有新改动，为避免覆盖新内容已拒绝撤销。')
  }
  const restoredIndexTree = await workspaceIndexAfterUndo(current, changeSet.baselineWorkspaceIndexTree, current.indexTree!)
  const beforeUndoIndexTree = current.indexTree!
  const applyArgs = ['apply', '--binary', '--whitespace=nowarn', changeSet.patchPath]
  await git(current.repoRoot, ['apply', '--reverse', '--check', ...applyArgs.slice(1)])
  try {
    await git(current.repoRoot, ['apply', '--reverse', ...applyArgs.slice(1)])
    await git(current.repoRoot, ['read-tree', restoredIndexTree])
    const restored = await captureWorkspaceTree(workspacePath)
    if (!restored || restored.worktreeTree !== changeSet.baselineTree || restored.indexTree !== restoredIndexTree || restored.workspaceIndexTree !== changeSet.baselineWorkspaceIndexTree) throw new Error('撤销后的工作区校验失败。')
  } catch (error) {
    await git(current.repoRoot, ['apply', ...applyArgs.slice(1)]).catch(() => undefined)
    await git(current.repoRoot, ['read-tree', beforeUndoIndexTree]).catch(() => undefined)
    throw error
  }
}
