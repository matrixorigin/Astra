import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'

const cleanupScript = fileURLToPath(new URL('../scripts/cleanup-release.mjs', import.meta.url))

describe('release cleanup', () => {
  it('removes unpacked apps while preserving distributable files and worktree contents', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'astra-release-cleanup-'))
    const release = path.join(root, 'release')
    const armApp = path.join(release, 'mac-arm64', 'Astra Desktop.app')
    const intelApp = path.join(release, 'mac', 'Astra Desktop.app')
    const dmg = path.join(release, 'Astra Desktop-0.1.0-arm64.dmg')
    const manifest = path.join(release, 'release-manifest.json')
    const gitMetadata = path.join(root, '.git')
    const sourceFile = path.join(root, 'src', 'main.ts')

    try {
      mkdirSync(armApp, { recursive: true })
      mkdirSync(intelApp, { recursive: true })
      mkdirSync(path.dirname(sourceFile), { recursive: true })
      writeFileSync(dmg, 'fixture')
      writeFileSync(manifest, '{}\n')
      writeFileSync(gitMetadata, 'gitdir: /protected/worktree/.git\n')
      writeFileSync(sourceFile, 'export const preserved = true\n')
      execFileSync(process.execPath, [cleanupScript], { cwd: root, stdio: 'pipe' })

      expect(existsSync(path.dirname(armApp))).toBe(false)
      expect(existsSync(path.dirname(intelApp))).toBe(false)
      expect(existsSync(dmg)).toBe(true)
      expect(existsSync(manifest)).toBe(true)
      expect(readFileSync(gitMetadata, 'utf8')).toContain('/protected/worktree/.git')
      expect(readFileSync(sourceFile, 'utf8')).toContain('preserved = true')
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })
})
