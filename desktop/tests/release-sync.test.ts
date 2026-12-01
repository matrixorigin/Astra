import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { createHash } from 'node:crypto'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import {
  assertReleasableStatus,
  assertRuntimeBuild,
  createReleaseManifest,
  installedProcessPattern,
  recordInstallation,
  verifyInstalledApp,
  verifyReleaseManifest,
} from '../scripts/release-utils.mjs'

describe('release manifest and installation verification', () => {
  let root = ''
  let releaseDir = ''
  let appPath = ''
  let artifactPath = ''
  let updateZipPath = ''

  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-release-sync-'))
    releaseDir = path.join(root, 'release')
    appPath = path.join(releaseDir, `mac-${process.arch}`, 'Astra Desktop.app')
    artifactPath = path.join(releaseDir, 'Astra Desktop-0.1.0-arm64.dmg')
    updateZipPath = path.join(releaseDir, 'Astra Desktop-0.1.0-arm64-mac.zip')
    await mkdir(path.dirname(artifactPath), { recursive: true })
    await mkdir(path.join(appPath, 'Contents', 'Resources'), { recursive: true })
    await writeFile(path.join(root, 'package.json'), JSON.stringify({
      version: '0.1.0',
      build: { productName: 'Astra Desktop' },
    }))
    await writeFile(artifactPath, 'signed dmg fixture')
    await writeFile(updateZipPath, 'signed update zip fixture')
    await writeFile(path.join(appPath, 'Contents', 'Resources', 'app.asar'), 'application fixture')
  })

  afterEach(async () => {
    await rm(root, { recursive: true, force: true })
  })

  async function manifestFixture() {
    return createReleaseManifest({
      repoRoot: root,
      releaseDir,
      artifactPaths: [artifactPath, updateZipPath],
      appEntries: [{ arch: process.arch, appPath }],
      commit: '1234567890abcdef',
      builtAt: '2026-11-28T06:00:00.000Z',
    })
  }

  it('records the source commit and verifies artifact size and hashes', async () => {
    const { manifest, manifestPath } = await manifestFixture()
    expect(manifest.commit).toEqual({ full: '1234567890abcdef', short: '1234567' })
    expect(manifest.builtAt).toBe('2026-11-28T06:00:00.000Z')
    expect(manifest.artifacts[0].bytes).toBe(Buffer.byteLength('signed dmg fixture'))
    expect(manifest.artifacts[0].sha256).toHaveLength(64)
    expect(manifest.apps[0].asarSha256).toHaveLength(64)
    await expect(verifyReleaseManifest(manifestPath)).resolves.toMatchObject({ version: '0.1.0' })
    const persisted = JSON.parse(await readFile(manifestPath, 'utf8'))
    expect(persisted.productName).toBe('Astra Desktop')
    expect(persisted.artifacts.map((artifact) => artifact.file)).toContain('latest-mac.yml')
    const updateMetadata = await readFile(path.join(releaseDir, 'latest-mac.yml'), 'utf8')
    const sha512 = createHash('sha512').update('signed update zip fixture').digest('base64')
    expect(updateMetadata).toContain('version: 0.1.0')
    expect(updateMetadata).toContain('url: "Astra Desktop-0.1.0-arm64-mac.zip"')
    expect(updateMetadata).toContain(`sha512: "${sha512}"`)
  })

  it('rejects a DMG that changed after the manifest was created', async () => {
    const { manifestPath } = await manifestFixture()
    await writeFile(artifactPath, 'tampered')
    await expect(verifyReleaseManifest(manifestPath)).rejects.toThrow('发布产物校验失败')
  })

  it('verifies the installed asar and records runtime verification', async () => {
    const { manifest, manifestPath } = await manifestFixture()
    await expect(verifyInstalledApp(appPath, manifest.apps[0].asarSha256)).resolves.toBe(manifest.apps[0].asarSha256)
    await expect(verifyInstalledApp(appPath, 'wrong-hash')).rejects.toThrow('安装内容校验失败')

    await recordInstallation(manifestPath, {
      path: appPath,
      runtimeCommit: '1234567',
      runtimeVersion: '0.1.0',
      settingsVisible: true,
      verifiedAt: '2026-11-28T06:01:00.000Z',
    })
    const verified = await verifyReleaseManifest(manifestPath)
    expect(verified.installation).toMatchObject({
      runtimeCommit: '1234567',
      runtimeVersion: '0.1.0',
      settingsVisible: true,
      verifiedAt: '2026-11-28T06:01:00.000Z',
    })
  })

  it('rejects a running app that does not match the release', async () => {
    const { manifest } = await manifestFixture()
    expect(() => assertRuntimeBuild(manifest, { appVersion: '0.1.0', commit: '1234567' })).not.toThrow()
    expect(() => assertRuntimeBuild(manifest, { appVersion: '0.1.0', commit: 'old0000' })).toThrow('运行版本不一致')
    expect(() => assertRuntimeBuild(manifest, { appVersion: '0.0.9', commit: '1234567' })).toThrow('运行版本不一致')
  })

  it('requires a clean source tree unless dirty mode is explicit', () => {
    expect(() => assertReleasableStatus('')).not.toThrow()
    expect(() => assertReleasableStatus(' M src/main/index.ts')).toThrow('干净的 Git 工作区')
    expect(() => assertReleasableStatus(' M src/main/index.ts', true)).not.toThrow()
  })

  it('uses a POSIX process pattern that allows launch arguments', () => {
    expect(installedProcessPattern('/Applications/Astra Desktop.app')).toBe(
      '^/Applications/Astra Desktop\\.app/Contents/MacOS/Astra Desktop([[:space:]].*)?$',
    )
  })
})
