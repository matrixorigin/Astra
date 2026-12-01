import { createHash } from 'node:crypto'
import { readFile, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'

export const RELEASE_MANIFEST = 'release-manifest.json'

export async function sha256File(filePath) {
  const digest = createHash('sha256')
  digest.update(await readFile(filePath))
  return digest.digest('hex')
}

async function createMacUpdateMetadata({ releaseDir, version, artifactPaths, builtAt }) {
  const zipPaths = artifactPaths.filter((artifactPath) => artifactPath.endsWith('.zip'))
  if (zipPaths.length === 0) return []
  const files = await Promise.all(zipPaths.map(async (artifactPath) => {
    const digest = createHash('sha512')
    digest.update(await readFile(artifactPath))
    return {
      file: path.basename(artifactPath),
      sha512: digest.digest('base64'),
      size: (await stat(artifactPath)).size,
    }
  }))
  const primary = files[0]
  const lines = [
    `version: ${version}`,
    'files:',
    ...files.flatMap((file) => [
      `  - url: ${JSON.stringify(file.file)}`,
      `    sha512: ${JSON.stringify(file.sha512)}`,
      `    size: ${file.size}`,
    ]),
    `path: ${JSON.stringify(primary.file)}`,
    `sha512: ${JSON.stringify(primary.sha512)}`,
    `releaseDate: ${JSON.stringify(builtAt)}`,
  ]
  const metadataPath = path.join(releaseDir, 'latest-mac.yml')
  await writeFile(metadataPath, `${lines.join('\n')}\n`, 'utf8')
  return [metadataPath]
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
  const metadataPaths = await createMacUpdateMetadata({ releaseDir, version: packageJson.version, artifactPaths, builtAt })
  const releaseArtifacts = [...new Set([...artifactPaths.filter((artifactPath) => !artifactPath.endsWith('latest-mac.yml')), ...metadataPaths])]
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
  if (!manifest.artifacts.some((artifact) => artifact.file.endsWith('.dmg')) || !manifest.artifacts.some((artifact) => artifact.file.endsWith('.zip')) || manifest.apps.length === 0) {
    throw new Error('发布清单需要至少一个 DMG、一个更新 ZIP 和一个展开应用。')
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
