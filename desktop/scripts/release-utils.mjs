import { createHash } from 'node:crypto'
import { readFile, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'

export const RELEASE_MANIFEST = 'release-manifest.json'

export async function sha256File(filePath) {
  const digest = createHash('sha256')
  digest.update(await readFile(filePath))
  return digest.digest('hex')
}

export function assertReleasableStatus(status, allowDirty = false) {
  if (status.trim() && !allowDirty) {
    throw new Error('发布要求干净的 Git 工作区。请先提交改动，或仅在开发验收时显式使用 --allow-dirty。')
  }
}

export function installedProcessPattern(appPath) {
  const executable = `${appPath}/Contents/MacOS/Astra Desktop`
  const escaped = executable.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  return `^${escaped}([[:space:]].*)?$`
}

export function assertRuntimeBuild(manifest, runtime) {
  if (runtime.appVersion !== manifest.version || runtime.commit !== manifest.commit.short) {
    throw new Error(`运行版本不一致：期望 ${manifest.version} (${manifest.commit.short})，实际 ${runtime.appVersion} (${runtime.commit})`)
  }
}

export async function createReleaseManifest({
  repoRoot,
  releaseDir,
  artifactPaths,
  appEntries,
  commit,
  builtAt = new Date().toISOString(),
}) {
  const packageJson = JSON.parse(await readFile(path.join(repoRoot, 'package.json'), 'utf8'))
  const manifestPath = path.join(releaseDir, RELEASE_MANIFEST)
  const releaseArtifacts = [...new Set(artifactPaths.filter((artifactPath) => artifactPath.endsWith('.dmg')))]
  const manifest = {
    schemaVersion: 1,
    productName: packageJson.build.productName,
    version: packageJson.version,
    commit: { full: commit, short: commit.slice(0, 7) },
    builtAt,
    artifacts: await Promise.all(releaseArtifacts.map(async (artifactPath) => {
      const details = await stat(artifactPath)
      return {
        file: path.basename(artifactPath),
        bytes: details.size,
        sha256: await sha256File(artifactPath),
      }
    })),
    apps: await Promise.all(appEntries.map(async ({ appPath, arch }) => ({
      arch,
      appOutDir: path.basename(path.dirname(appPath)),
      asarSha256: await sha256File(path.join(appPath, 'Contents', 'Resources', 'app.asar')),
    }))),
  }
  if (!manifest.artifacts.some((artifact) => artifact.file.endsWith('.dmg')) || manifest.apps.length === 0) {
    throw new Error('发布清单需要至少一个 DMG 和一个展开应用。')
  }
  await writeFile(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8')
  return { manifest, manifestPath }
}

export async function verifyInstalledApp(appPath, expectedAsarSha256) {
  const actual = await sha256File(path.join(appPath, 'Contents', 'Resources', 'app.asar'))
  if (actual !== expectedAsarSha256) {
    throw new Error(`安装内容校验失败：${appPath}`)
  }
  return actual
}

export async function recordInstallation(manifestPath, installation) {
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8'))
  manifest.installation = {
    path: installation.path,
    verifiedAt: installation.verifiedAt || new Date().toISOString(),
    runtimeCommit: installation.runtimeCommit,
    runtimeVersion: installation.runtimeVersion,
    settingsVisible: installation.settingsVisible === true,
  }
  await writeFile(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8')
  return manifest
}

export async function verifyReleaseManifest(manifestPath) {
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8'))
  if (manifest.schemaVersion !== 1 || !Array.isArray(manifest.artifacts) || manifest.artifacts.length === 0) {
    throw new Error('发布清单格式无效。')
  }
  const releaseDir = path.dirname(manifestPath)
  for (const artifact of manifest.artifacts) {
    const artifactPath = path.join(releaseDir, artifact.file)
    const [actualHash, details] = await Promise.all([sha256File(artifactPath), stat(artifactPath)])
    if (actualHash !== artifact.sha256 || details.size !== artifact.bytes) {
      throw new Error(`发布产物校验失败：${artifact.file}`)
    }
  }
  if (manifest.installation) {
    const appEntry = manifest.apps.find((app) => app.arch === process.arch)
    if (!appEntry) throw new Error(`发布清单不包含当前架构：${process.arch}`)
    await verifyInstalledApp(manifest.installation.path, appEntry.asarSha256)
  }
  return manifest
}
