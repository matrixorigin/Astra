import { execFile } from 'node:child_process'
import { createReadStream } from 'node:fs'
import { mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { app } from 'electron'
import type { WorkspaceChangeSet, WorkspaceFileChange } from '@shared/types'

const execute = promisify(execFile)
const MAX_PATCH_BYTES = 10 * 1024 * 1024
const MAX_LISTED_FILES = 200
const patchLimitHint = '改动超过 10 MB，无法在应用内审阅。请在工作区查看文件改动。'

export type WorkspaceTreeSnapshot = {
  repoRoot: string
  workspaceRelative: string
  worktreeTree: string
  objectRoot: string
  objectEnvironment: NodeJS.ProcessEnv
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

export async function captureWorkspaceTree(workspacePath: string, baseline?: WorkspaceTreeSnapshot): Promise<WorkspaceTreeSnapshot | null> {
  const resolvedWorkspace = await realpath(workspacePath).catch(() => null)
  if (!resolvedWorkspace) return null
  const repoRoot = (await git(resolvedWorkspace, ['rev-parse', '--show-toplevel']).catch(() => null))?.stdout.trim()
  if (!repoRoot) return null
  const resolvedRepoRoot = await realpath(repoRoot)
  const workspaceRelative = path.relative(resolvedRepoRoot, resolvedWorkspace) || '.'
  if (baseline && (baseline.repoRoot !== resolvedRepoRoot || baseline.workspaceRelative !== workspaceRelative)) return null
  const objectRoot = baseline?.objectRoot || await mkdtemp(path.join(os.tmpdir(), 'astra-change-objects-'))
  try {
    let objectEnvironment = baseline?.objectEnvironment
    if (!objectEnvironment) {
      const originalObjects = (await git(resolvedRepoRoot, ['rev-parse', '--path-format=absolute', '--git-path', 'objects'])).stdout.trim()
      const objectDirectory = path.join(objectRoot, 'objects')
      await mkdir(objectDirectory, { mode: 0o700 })
      objectEnvironment = {
        ...process.env,
        GIT_OBJECT_DIRECTORY: objectDirectory,
        GIT_ALTERNATE_OBJECT_DIRECTORIES: [JSON.stringify(originalObjects), process.env.GIT_ALTERNATE_OBJECT_DIRECTORIES]
          .filter(Boolean).join(path.delimiter),
      }
    }
    const indexRoot = await mkdtemp(path.join(objectRoot, 'index-'))
    try {
      const env = { ...objectEnvironment, GIT_INDEX_FILE: path.join(indexRoot, 'index') }
      const hasHead = await git(resolvedRepoRoot, ['rev-parse', '--verify', 'HEAD'], { env }).then(() => true).catch(() => false)
      await git(resolvedRepoRoot, ['read-tree', hasHead ? 'HEAD' : '--empty'], { env })
      await git(resolvedWorkspace, ['add', '-A', '--', '.'], { env })
      const worktreeTree = (await git(resolvedRepoRoot, ['write-tree'], { env })).stdout.trim()
      return { repoRoot: resolvedRepoRoot, workspaceRelative, worktreeTree, objectRoot, objectEnvironment }
    } finally {
      await rm(indexRoot, { recursive: true, force: true })
    }
  } catch (error) {
    if (!baseline) await rm(objectRoot, { recursive: true, force: true })
    throw error
  }
}

export async function disposeWorkspaceTree(snapshot: WorkspaceTreeSnapshot | null | undefined): Promise<void> {
  if (snapshot) await rm(snapshot.objectRoot, { recursive: true, force: true })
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
  const after = await captureWorkspaceTree(workspacePath, baseline)
  if (!after || after.worktreeTree === baseline.worktreeTree) return null
  const pathArgs = ['--', baseline.workspaceRelative]
  const gitObjects = { env: baseline.objectEnvironment }
  const [patchResult, numstat, nameStatus] = await Promise.all([
    git(after.repoRoot, ['diff', '--binary', '--full-index', '--no-ext-diff', '--unified=3', baseline.worktreeTree, after.worktreeTree, ...pathArgs], gitObjects)
      .catch((error: NodeJS.ErrnoException) => {
        if (error.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' && error.message.startsWith('stdout ')) return null
        throw error
      }),
    git(after.repoRoot, ['diff', '--numstat', '-M', baseline.worktreeTree, after.worktreeTree, ...pathArgs], gitObjects),
    git(after.repoRoot, ['diff', '--name-status', '-M', baseline.worktreeTree, after.worktreeTree, ...pathArgs], gitObjects),
  ])
  const stats = parseNumstat(numstat.stdout)
  const changes = parseNameStatus(nameStatus.stdout)
  const files: WorkspaceFileChange[] = changes.map((change, index) => ({
    ...change,
    additions: stats[index]?.additions || 0,
    deletions: stats[index]?.deletions || 0,
  }))
  const patch = patchResult?.stdout
  const tooLarge = patch === undefined || Buffer.byteLength(patch, 'utf8') > MAX_PATCH_BYTES
  let patchPath = ''
  if (!tooLarge && patch !== undefined) {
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
    files: files.slice(0, MAX_LISTED_FILES),
    fileCount: files.length,
    additions: stats.reduce((total, item) => total + item.additions, 0),
    deletions: stats.reduce((total, item) => total + item.deletions, 0),
    patchPath,
    ...(tooLarge ? { unavailableReason: patchLimitHint } : {}),
  }
}

export async function readWorkspaceChangeSetPatch(changeSet: WorkspaceChangeSet): Promise<string> {
  if (!changeSet.patchPath) throw new Error(changeSet.unavailableReason || '这次任务没有可审阅的 Diff。')
  if (!isPathInside(changeSetRoot(), changeSet.patchPath)) throw new Error('改动记录路径无效。')
  // The inclusive end offset reads at most one byte beyond the limit.
  const chunks: Buffer[] = []
  let size = 0
  for await (const chunk of createReadStream(changeSet.patchPath, { start: 0, end: MAX_PATCH_BYTES })) {
    size += chunk.length
    if (size > MAX_PATCH_BYTES) throw new Error(patchLimitHint)
    chunks.push(chunk)
  }
  return Buffer.concat(chunks, size).toString('utf8')
}
