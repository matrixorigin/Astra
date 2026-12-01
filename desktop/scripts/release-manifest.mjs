import { execFile } from 'node:child_process'
import { access, readFile, readdir } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { createReleaseManifest } from './release-utils.mjs'

const execute = promisify(execFile)
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const releaseDir = path.join(repoRoot, 'release')
const packageJson = JSON.parse(await readFile(path.join(repoRoot, 'package.json'), 'utf8'))
const { stdout: commitOutput } = await execute('git', ['rev-parse', 'HEAD'], { cwd: repoRoot })
const prefix = `Astra Desktop-${packageJson.version}`
const artifactPaths = (await readdir(releaseDir))
  .filter((file) => (file.startsWith(prefix) && (file.endsWith('.dmg') || file.endsWith('.zip'))) || file === 'latest-mac.yml')
  .map((file) => path.join(releaseDir, file))
const appEntries = []
for (const [arch, directory] of [['arm64', 'mac-arm64'], ['x64', 'mac']]) {
  const appPath = path.join(releaseDir, directory, 'Astra Desktop.app')
  try {
    await access(path.join(appPath, 'Contents', 'Resources', 'app.asar'))
    appEntries.push({ arch, appPath })
  } catch {
    // This architecture was not part of the current build.
  }
}

try {
  const { manifestPath } = await createReleaseManifest({ repoRoot, releaseDir, artifactPaths, appEntries, commit: commitOutput.trim() })
  console.log(`发布清单已生成：${manifestPath}`)
} catch (error) {
  console.error(error instanceof Error ? error.message : error)
  process.exitCode = 1
}
