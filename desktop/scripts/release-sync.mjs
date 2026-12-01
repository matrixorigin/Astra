import { execFile } from 'node:child_process'
import { access, mkdir, mkdtemp, readFile, rename, rm } from 'node:fs/promises'
import net from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import electronBuilder from 'electron-builder'
import {
  assertReleasableStatus,
  createReleaseManifest,
  installedProcessPattern,
  recordInstallation,
  verifyInstalledApp,
  verifyReleaseManifest,
} from './release-utils.mjs'

const execute = promisify(execFile)
const { Arch, Platform, build } = electronBuilder
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const releaseDir = path.join(repoRoot, 'release')
const installedAppPath = process.env.ASTRA_INSTALL_PATH || '/Applications/Astra Desktop.app'
const args = new Set(process.argv.slice(2))
const allowDirty = args.has('--allow-dirty')
const skipChecks = args.has('--skip-checks')
const noInstall = args.has('--no-install')
const allArchs = args.has('--all-archs')
const verifyOnly = args.has('--verify')
const manifestPath = path.join(releaseDir, 'release-manifest.json')

async function run(command, commandArgs, options = {}) {
  await execute(command, commandArgs, { cwd: repoRoot, maxBuffer: 10 * 1024 * 1024, ...options })
}

async function delay(ms) {
  await new Promise((resolve) => setTimeout(resolve, ms))
}

async function installedPid() {
  try {
    const { stdout } = await execute('pgrep', ['-f', installedProcessPattern(installedAppPath)])
    return stdout.trim().split(/\r?\n/)[0] || ''
  } catch {
    return ''
  }
}

async function quitInstalledApp() {
  if (!await installedPid()) return
  await execute('osascript', ['-e', 'tell application "Astra Desktop" to quit'])
  for (let attempt = 0; attempt < 120; attempt++) {
    if (!await installedPid()) return
    await delay(250)
  }
  throw new Error('旧应用未在 30 秒内退出，已停止安装且未替换任何文件。')
}

async function freePort() {
  const server = net.createServer()
  await new Promise((resolve, reject) => {
    server.listen(0, '127.0.0.1', resolve)
    server.once('error', reject)
  })
  const address = server.address()
  const port = typeof address === 'object' && address ? address.port : 0
  await new Promise((resolve) => server.close(resolve))
  if (!port) throw new Error('无法分配安装验收端口。')
  return String(port)
}

async function verifyRuntime(manifest) {
  const port = await freePort()
  const runtimeRoot = await mkdtemp(path.join(os.tmpdir(), 'astra-desktop-release-verification-'))
  const stateRoot = path.join(runtimeRoot, 'state')
  const userDataDir = path.join(runtimeRoot, 'electron')
  const homeDir = path.join(runtimeRoot, 'home')
  await mkdir(stateRoot)
  await mkdir(userDataDir)
  await mkdir(homeDir)
  try {
    await execute('open', ['-n', '-a', installedAppPath,
      '--env', `HOME=${homeDir}`,
      '--env', `ASTRA_LOCAL_STATE_ROOT=${stateRoot}`,
      '--args', `--remote-debugging-port=${port}`, `--user-data-dir=${userDataDir}`,
    ])
    await run(process.execPath, [path.join(repoRoot, 'scripts', 'verify-installed.mjs')], {
      env: { ...process.env, ASTRA_VERIFY_PORT: port, ASTRA_VERIFY_MANIFEST: manifestPath },
    })
  } finally {
    await quitInstalledApp()
    await rm(runtimeRoot, { recursive: true, force: true })
  }
  const evidence = JSON.parse(await readFile(path.join(releaseDir, 'verification', 'runtime.json'), 'utf8'))
  await recordInstallation(manifestPath, {
    path: installedAppPath,
    runtimeCommit: evidence.runtime.commit,
    runtimeVersion: evidence.runtime.appVersion,
    settingsVisible: evidence.settingsVisible,
  })
  return evidence
}

async function installAndVerify(manifest) {
  const appEntry = manifest.apps.find((app) => app.arch === process.arch)
  if (!appEntry) throw new Error(`没有适用于 ${process.arch} 的发布应用。`)
  const packagedAppPath = path.join(releaseDir, appEntry.appOutDir, 'Astra Desktop.app')
  const backupRoot = path.join(os.tmpdir(), 'astra-desktop-release-backups')
  await mkdir(backupRoot, { recursive: true })
  let backupPath = ''
  let installedExisted = false
  try {
    await access(installedAppPath)
    installedExisted = true
  } catch {
    installedExisted = false
  }

  await quitInstalledApp()
  if (installedExisted) {
    backupPath = path.join(backupRoot, `Astra Desktop-${Date.now()}.app`)
    await rename(installedAppPath, backupPath)
  }

  try {
    await execute('ditto', [packagedAppPath, installedAppPath])
    await verifyInstalledApp(installedAppPath, appEntry.asarSha256)
    await execute('codesign', ['--verify', '--deep', '--strict', installedAppPath])
    const evidence = await verifyRuntime(manifest)
    await execute('open', ['-a', installedAppPath])
    console.log(`安装与运行核验通过：${manifest.version} (${manifest.commit.short})`)
    return evidence
  } catch (error) {
    await quitInstalledApp().catch(() => undefined)
    await rm(installedAppPath, { recursive: true, force: true })
    if (backupPath) {
      await rename(backupPath, installedAppPath)
      await execute('open', ['-a', installedAppPath]).catch(() => undefined)
    }
    throw new Error(`安装核验失败，已恢复旧版本。${error instanceof Error ? ` 原因：${error.message}` : ''}`, { cause: error })
  }
}

try {
  if (verifyOnly) {
    const manifest = await verifyReleaseManifest(manifestPath)
    console.log(JSON.stringify({ verified: true, version: manifest.version, commit: manifest.commit.short, installation: manifest.installation || null }, null, 2))
    process.exit(0)
  }
  if (process.platform !== 'darwin') throw new Error('本地自动安装目前仅支持 macOS。')
  if (!['arm64', 'x64'].includes(process.arch)) throw new Error(`不支持当前架构：${process.arch}`)

  const { stdout: sourceStatus } = await execute('git', ['status', '--porcelain'], { cwd: repoRoot })
  assertReleasableStatus(sourceStatus, allowDirty)
  const { stdout: commitOutput } = await execute('git', ['rev-parse', 'HEAD'], { cwd: repoRoot })
  const commit = commitOutput.trim()
  console.log(`发布来源：${commit}${sourceStatus.trim() ? '（允许未提交改动的开发验收）' : ''}`)

  if (!skipChecks) {
    console.log('执行发布前检查…')
    await run('pnpm', ['typecheck'])
    await run('pnpm', ['test'])
  }
  const { stdout: currentCommit } = await execute('git', ['rev-parse', 'HEAD'], { cwd: repoRoot })
  if (currentCommit.trim() !== commit) throw new Error('发布期间 HEAD 已变化，请基于最新提交重新开始。')

  await run('pnpm', ['build'])
  await run('pnpm', ['exec', 'electron', '--version'])
  console.log(`使用本机 Electron 构建 ${allArchs ? 'Intel 与 Apple Silicon' : process.arch} DMG 与更新 ZIP…`)
  const packageJson = JSON.parse(await readFile(path.join(repoRoot, 'package.json'), 'utf8'))
  const targets = allArchs
    ? Platform.MAC.createTarget(['dmg', 'zip'], Arch.x64, Arch.arm64)
    : Platform.MAC.createTarget(['dmg', 'zip'], Arch[process.arch])
  const artifactPaths = await build({
    targets,
    projectDir: repoRoot,
    config: {
      ...packageJson.build,
      directories: { ...packageJson.build.directories, output: releaseDir },
      electronDist: path.join(repoRoot, 'node_modules', 'electron', 'dist'),
    },
  })
  const releaseArtifacts = artifactPaths.filter((artifact) => artifact.endsWith('.dmg') || artifact.endsWith('.zip') || artifact.endsWith('latest-mac.yml'))
  const appOutDir = process.arch === 'arm64' ? 'mac-arm64' : 'mac'
  const appEntries = allArchs
    ? [
      { arch: 'arm64', appPath: path.join(releaseDir, 'mac-arm64', 'Astra Desktop.app') },
      { arch: 'x64', appPath: path.join(releaseDir, 'mac', 'Astra Desktop.app') },
    ]
    : [{ arch: process.arch, appPath: path.join(releaseDir, appOutDir, 'Astra Desktop.app') }]
  const { manifest } = await createReleaseManifest({
    repoRoot,
    releaseDir,
    artifactPaths: releaseArtifacts,
    appEntries,
    commit,
  })
  console.log(`发布清单：${manifestPath}`)
  await run(process.execPath, [path.join(repoRoot, 'scripts', 'build-update-feed.mjs')])

  if (!noInstall) {
    await installAndVerify(manifest)
    await run(process.execPath, [path.join(repoRoot, 'scripts', 'build-update-feed.mjs')])
  }
  await verifyReleaseManifest(manifestPath)
  console.log(JSON.stringify({ verified: true, version: manifest.version, commit: manifest.commit.short, installed: !noInstall, manifestPath }, null, 2))
} catch (error) {
  console.error(error instanceof Error ? error.stack || error.message : error)
  process.exit(1)
}
