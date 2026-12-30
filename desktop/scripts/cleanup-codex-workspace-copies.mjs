#!/usr/bin/env node
import { spawn, execFile } from 'node:child_process'
import { createHash } from 'node:crypto'
import { createReadStream } from 'node:fs'
import { lstat, readFile, readdir, readlink, realpath, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { pathToFileURL } from 'node:url'

const execute = promisify(execFile)
const excludedDirectories = new Set([
  'node_modules', '.venv', 'venv', '__pycache__', '.pytest_cache', '.mypy_cache', '.ruff_cache',
  '.cache', '.next', '.nuxt', 'coverage', 'target', 'Pods', 'DerivedData', '.gradle',
  'astra-desktop-worktrees', 'out', 'release', '.runtime', '.tmp', 'qa-results',
  'test-results', 'test-evidence', 'playwright-report', 'retest',
])
const excludedResultPaths = ['moi-automation-migration/evidence', 'production-compat-test/results']

function isInside(root, target) {
  const relative = path.relative(root, target)
  return Boolean(relative) && !relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative)
}

function excluded(relative) {
  const segments = relative.split(path.sep)
  const normalized = segments.join('/')
  return segments.includes('.git') || segments.some((segment) => excludedDirectories.has(segment))
    || excludedResultPaths.some((value) => normalized === value || normalized.startsWith(`${value}/`))
}

async function git(repository, args) {
  const { stdout } = await execute('git', ['-C', repository, ...args], { timeout: 120_000, maxBuffer: 16 * 1024 * 1024 })
  return stdout.trim()
}

async function gitRoot(repository) {
  return realpath(await git(repository, ['rev-parse', '--show-toplevel']))
}

async function gitHead(repository) {
  return git(repository, ['rev-parse', '--verify', 'HEAD']).catch(() => '')
}

function hashGitDiff(repository) {
  return new Promise((resolve, reject) => {
    const child = spawn('git', ['-C', repository, 'diff', '--binary', '--full-index', '--no-ext-diff', 'HEAD'], { stdio: ['ignore', 'pipe', 'pipe'] })
    const hash = createHash('sha256')
    let error = ''
    child.stdout.on('data', (chunk) => hash.update(chunk))
    child.stderr.on('data', (chunk) => { error += chunk.toString() })
    child.on('error', reject)
    child.on('close', (code) => code === 0 ? resolve(hash.digest('hex')) : reject(new Error(error || `git diff exited ${code}`)))
  })
}

async function hashFile(filePath) {
  const entry = await lstat(filePath)
  const hash = createHash('sha256')
  if (entry.isSymbolicLink()) {
    hash.update(`symlink:${await readlink(filePath)}`)
    return hash.digest('hex')
  }
  if (!entry.isFile()) return ''
  await new Promise((resolve, reject) => {
    const input = createReadStream(filePath)
    input.on('data', (chunk) => hash.update(chunk))
    input.on('error', reject)
    input.on('end', resolve)
  })
  return hash.digest('hex')
}

async function extraFiles(repository) {
  const files = new Set()
  for (const args of [
    ['ls-files', '-z', '--others', '--exclude-standard'],
    ['ls-files', '-z', '--others', '--ignored', '--exclude-standard'],
  ]) {
    const output = await git(repository, args)
    for (const relative of output.split('\0')) {
      if (relative && !excluded(relative)) files.add(relative)
    }
  }
  return [...files].sort()
}

async function compareExtraFiles(source, copy) {
  const [sourceFiles, copyFiles] = await Promise.all([extraFiles(source), extraFiles(copy)])
  if (JSON.stringify(sourceFiles) !== JSON.stringify(copyFiles)) return false
  for (const relative of sourceFiles) {
    const [sourceHash, copyHash] = await Promise.all([hashFile(path.join(source, relative)), hashFile(path.join(copy, relative))])
    if (sourceHash !== copyHash) return false
  }
  return true
}

async function compareGitWorkspace(source, copy) {
  const [sourceRoot, copyRoot] = await Promise.all([gitRoot(source), gitRoot(copy)])
  const [sourceHead, copyHead] = await Promise.all([gitHead(sourceRoot), gitHead(copyRoot)])
  if (!sourceHead || sourceHead !== copyHead) return { matches: false, reason: 'source-head-changed' }
  const [sourceDiff, copyDiff] = await Promise.all([hashGitDiff(sourceRoot), hashGitDiff(copyRoot)])
  if (sourceDiff !== copyDiff) return { matches: false, reason: 'working-tree-changed' }
  if (!await compareExtraFiles(sourceRoot, copyRoot)) return { matches: false, reason: 'untracked-or-ignored-changed' }
  return { matches: true, reason: 'unchanged' }
}

async function fileInventory(root, directory = root, output = []) {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const entryPath = path.join(directory, entry.name)
    const relative = path.relative(root, entryPath)
    if (excluded(relative)) continue
    if (entry.isDirectory() && !entry.isSymbolicLink()) await fileInventory(root, entryPath, output)
    else output.push(relative)
  }
  return output.sort()
}

async function compareFileWorkspace(source, copy) {
  const [sourceFiles, copyFiles] = await Promise.all([fileInventory(source), fileInventory(copy)])
  if (JSON.stringify(sourceFiles) !== JSON.stringify(copyFiles)) return { matches: false, reason: 'files-changed' }
  for (const relative of sourceFiles) {
    const [sourceHash, copyHash] = await Promise.all([hashFile(path.join(source, relative)), hashFile(path.join(copy, relative))])
    if (sourceHash !== copyHash) return { matches: false, reason: 'files-changed' }
  }
  return { matches: true, reason: 'unchanged' }
}

async function pathSize(container) {
  const { stdout } = await execute('du', ['-sk', container], { timeout: 120_000 })
  return Number(stdout.trim().split(/\s+/)[0]) * 1024
}

async function assess(container, marker) {
  const source = marker.sourcePath
  const project = path.resolve(container, marker.projectPath || 'project')
  if (!isInside(container, project)) return { action: 'keep', reason: 'invalid-project-path' }
  const resolvedSource = await realpath(source).catch(() => '')
  if (!resolvedSource) return { action: 'keep', reason: 'source-missing' }
  if (resolvedSource === container || isInside(resolvedSource, container) || isInside(container, resolvedSource)) {
    return { action: 'keep', reason: 'source-overlap' }
  }
  try {
    const comparison = marker.mode === 'git'
      ? await compareGitWorkspace(resolvedSource, project)
      : await compareFileWorkspace(resolvedSource, project)
    return comparison.matches ? { action: 'replace', reason: comparison.reason } : { action: 'keep', reason: comparison.reason }
  } catch (error) {
    return { action: 'keep', reason: `comparison-failed: ${error instanceof Error ? error.message : String(error)}` }
  }
}

export async function cleanupLegacyWorkspaces({ root, apply = false }) {
  const resolvedRoot = await realpath(root)
  const codexWorktrees = path.join(os.homedir(), '.codex', 'worktrees')
  if (isInside(codexWorktrees, resolvedRoot)) throw new Error('Refusing to clean Codex-managed worktrees.')
  const results = []
  for (const entry of await readdir(resolvedRoot, { withFileTypes: true })) {
    if (!entry.isDirectory() || entry.name.startsWith('.')) continue
    const container = path.join(resolvedRoot, entry.name)
    let marker
    try {
      marker = JSON.parse(await readFile(path.join(container, 'import.json'), 'utf8'))
    } catch {
      results.push({ container, action: 'keep', reason: 'missing-or-invalid-marker', bytes: 0 })
      continue
    }
    if (marker.version !== 1 || typeof marker.sourcePath !== 'string') {
      results.push({ container, sourcePath: marker.sourcePath, action: 'keep', reason: 'not-legacy-copy', bytes: 0 })
      continue
    }
    const verdict = await assess(container, marker)
    const bytes = verdict.action === 'replace' ? await pathSize(container) : 0
    const result = { container, sourcePath: marker.sourcePath, ...verdict, bytes }
    if (apply && verdict.action === 'replace') {
      if (path.dirname(container) !== resolvedRoot) throw new Error(`Unsafe cleanup path: ${container}`)
      await rm(container, { recursive: true, force: false })
      result.action = 'removed'
    }
    results.push(result)
  }
  return {
    apply,
    root: resolvedRoot,
    results,
    summary: {
      total: results.length,
      replaceable: results.filter((result) => result.action === 'replace' || result.action === 'removed').length,
      removed: results.filter((result) => result.action === 'removed').length,
      kept: results.filter((result) => result.action === 'keep').length,
      bytes: results.reduce((total, result) => total + result.bytes, 0),
    },
  }
}

async function main() {
  const args = process.argv.slice(2)
  const rootIndex = args.indexOf('--root')
  const root = rootIndex >= 0 ? args[rootIndex + 1] : path.join(os.homedir(), 'Library', 'Application Support', 'astra-desktop', 'workspaces', 'codex')
  if (!root) throw new Error('--root requires a directory')
  const apply = args.includes('--apply')
  const report = await cleanupLegacyWorkspaces({ root, apply })
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`)
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  await main()
}
