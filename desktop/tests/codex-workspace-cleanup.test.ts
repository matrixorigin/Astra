import { execFileSync, spawnSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'

const cleanupScript = fileURLToPath(new URL('../scripts/cleanup-codex-workspace-copies.mjs', import.meta.url))

function git(repository: string, ...args: string[]) {
  return execFileSync('git', ['-C', repository, ...args], { encoding: 'utf8' })
}

function legacyGitCopy(root: string, name: string) {
  const source = path.join(root, `${name}-source`)
  const container = path.join(root, 'imported', name)
  const copy = path.join(container, 'repository')
  mkdirSync(source, { recursive: true })
  writeFileSync(path.join(source, 'tracked.txt'), `${name}\n`)
  git(source, 'init', '--quiet')
  git(source, 'config', 'user.name', 'Test')
  git(source, 'config', 'user.email', 'test@example.invalid')
  git(source, 'add', '.')
  git(source, 'commit', '--quiet', '-m', 'Initial')
  mkdirSync(container, { recursive: true })
  git(source, 'clone', '--quiet', '--no-local', source, copy)
  writeFileSync(path.join(container, 'import.json'), `${JSON.stringify({
    version: 1,
    sourcePath: source,
    sourceAvailable: true,
    importedAt: new Date().toISOString(),
    mode: 'git',
    projectPath: 'repository',
  })}\n`)
  return { source, container, copy }
}

function runCleanup(root: string, apply = false) {
  const result = spawnSync(process.execPath, [cleanupScript, '--root', path.join(root, 'imported'), ...(apply ? ['--apply'] : [])], {
    encoding: 'utf8',
  })
  expect(result.status, result.stderr).toBe(0)
  return JSON.parse(result.stdout)
}

describe('Codex legacy workspace cleanup', () => {
  it('dry-runs unchanged copies without deleting them and ignores generated results', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'astra-codex-cleanup-'))
    try {
      const legacy = legacyGitCopy(root, 'unchanged')
      mkdirSync(path.join(legacy.source, '.runtime'), { recursive: true })
      writeFileSync(path.join(legacy.source, '.runtime', 'source-only.db'), 'regenerable')
      const report = runCleanup(root)
      expect(report.summary).toMatchObject({ total: 1, replaceable: 1, removed: 0, kept: 0 })
      expect(report.summary.bytes).toBeGreaterThan(0)
      expect(existsSync(legacy.container)).toBe(true)
      expect(existsSync(path.join(legacy.source, 'tracked.txt'))).toBe(true)
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  it('removes only unchanged copies on apply and preserves Astra-side edits', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'astra-codex-cleanup-'))
    try {
      const unchanged = legacyGitCopy(root, 'unchanged')
      const changed = legacyGitCopy(root, 'changed')
      writeFileSync(path.join(changed.copy, 'tracked.txt'), 'Astra edit\n')
      const report = runCleanup(root, true)
      expect(report.summary).toMatchObject({ total: 2, removed: 1, kept: 1 })
      expect(existsSync(unchanged.container)).toBe(false)
      expect(existsSync(changed.container)).toBe(true)
      expect(readFileSync(path.join(changed.copy, 'tracked.txt'), 'utf8')).toBe('Astra edit\n')
      expect(readFileSync(path.join(unchanged.source, 'tracked.txt'), 'utf8')).toBe('unchanged\n')
      expect(report.results.find((result: { sourcePath: string }) => result.sourcePath === changed.source).reason).toBe('working-tree-changed')
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })
})
