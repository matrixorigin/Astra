import { execFile, spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { access, lstat, mkdtemp, readFile, readdir, realpath, rename, rm } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'

const execute = promisify(execFile)
const inheritedEnvironmentKeys = ['HOME', 'ASTRA_LOCAL_STATE_ROOT', 'ASTRA_DESKTOP_UPDATE_FEED_URL']
const appBundleName = 'Astra Desktop.app'

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

async function plistValue(appPath: string, key: string): Promise<string> {
  const { stdout } = await execute('/usr/libexec/PlistBuddy', ['-c', `Print:${key}`, path.join(appPath, 'Contents', 'Info.plist')])
  return stdout.trim()
}

async function waitForExit(pid: number): Promise<void> {
  for (let attempt = 0; attempt < 480; attempt++) {
    try {
      process.kill(pid, 0)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ESRCH') return
      throw error
    }
    await delay(250)
  }
  throw new Error('旧应用未在更新安装前退出。')
}

async function launch(appPath: string, launchArgs: string[]): Promise<void> {
  const openArgs = ['-n', '-a', appPath]
  for (const key of inheritedEnvironmentKeys) {
    const value = process.env[key]
    if (value) openArgs.push('--env', `${key}=${value}`)
  }
  openArgs.push('--args', ...launchArgs)
  const launchEnvironment = { ...process.env }
  delete launchEnvironment.ELECTRON_RUN_AS_NODE
  await execute('open', openArgs, { env: launchEnvironment })
}

async function assertSafeArchive(archivePath: string): Promise<void> {
  const { stdout } = await execute('tar', ['-tf', archivePath])
  for (const rawEntry of stdout.split(/\r?\n/)) {
    const entry = rawEntry.trim().replace(/^\.\//, '').replace(/\/+$/, '')
    if (!entry || entry === appBundleName) continue
    if (path.isAbsolute(entry) || entry.split('/').includes('..') || !entry.startsWith(`${appBundleName}/`)) {
      throw new Error(`更新包包含不安全的文件路径：${rawEntry}`)
    }
  }
}

async function assertSafeSymlinks(rootPath: string): Promise<void> {
  async function walk(directory: string): Promise<void> {
    for (const entry of await readdir(directory)) {
      const entryPath = path.join(directory, entry)
      const details = await lstat(entryPath)
      if (details.isSymbolicLink()) {
        const target = await realpath(entryPath)
        if (target !== rootPath && !target.startsWith(`${rootPath}${path.sep}`)) {
          throw new Error(`更新包包含越界符号链接：${entryPath}`)
        }
      } else if (details.isDirectory()) {
        await walk(entryPath)
      }
    }
  }
  await walk(rootPath)
}

async function installAndRestart(): Promise<void> {
  const [appPath, previousPid, previousVersion, archivePath, expectedSha512, ...launchArgs] = process.argv.slice(2)
  const pid = Number(previousPid)
  if (!appPath || !Number.isInteger(pid) || pid <= 0 || !previousVersion || !archivePath || !expectedSha512) {
    throw new Error('更新安装参数无效。')
  }
  await waitForExit(pid)

  const stagingRoot = await mkdtemp(path.join(path.dirname(appPath), '.astra-desktop-update-'))
  const extractedAppPath = path.join(stagingRoot, appBundleName)
  const backupPath = path.join(path.dirname(appPath), `${appBundleName}.backup-${Date.now()}`)
  let backupCreated = false
  let replacementCreated = false
  let launched = false
  try {
    const digest = createHash('sha512')
    digest.update(await readFile(archivePath))
    if (digest.digest('base64') !== expectedSha512) throw new Error('更新包 SHA-512 校验失败。')
    await assertSafeArchive(archivePath)
    await execute('tar', ['-xf', archivePath, '-C', stagingRoot])
    await access(path.join(extractedAppPath, 'Contents', 'MacOS', 'Astra Desktop'))
    await assertSafeSymlinks(extractedAppPath)
    await execute('codesign', ['--verify', '--deep', '--strict', extractedAppPath])
    const currentIdentifier = await plistValue(appPath, 'CFBundleIdentifier')
    const nextIdentifier = await plistValue(extractedAppPath, 'CFBundleIdentifier')
    const nextVersion = await plistValue(extractedAppPath, 'CFBundleShortVersionString')
    if (nextIdentifier !== currentIdentifier || nextVersion !== previousVersion) {
      throw new Error('更新包的应用标识或版本不匹配。')
    }

    await rename(appPath, backupPath)
    backupCreated = true
    try {
      await rename(extractedAppPath, appPath)
      replacementCreated = true
    } catch (error) {
      await rename(backupPath, appPath)
      backupCreated = false
      throw error
    }
    await launch(appPath, launchArgs)
    launched = true
    const cleanup = spawn('/bin/sh', [
      '-c',
      'while kill -0 "$1" 2>/dev/null; do sleep 0.2; done; rm -rf -- "$2"',
      'astra-update-cleanup',
      String(process.pid),
      backupPath,
    ], { detached: true, stdio: 'ignore' })
    cleanup.once('error', () => undefined)
    cleanup.unref()
    backupCreated = false
  } catch (error) {
    if (!launched) {
      if (replacementCreated) await rm(appPath, { recursive: true, force: true }).catch(() => undefined)
      if (backupCreated) await rename(backupPath, appPath).catch(() => undefined)
      try {
        process.kill(pid, 0)
      } catch (processError) {
        if ((processError as NodeJS.ErrnoException).code === 'ESRCH') await launch(appPath, launchArgs).catch(() => undefined)
      }
    }
    throw error
  } finally {
    await rm(stagingRoot, { recursive: true, force: true }).catch(() => undefined)
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  void installAndRestart().catch((error) => {
    console.error(error instanceof Error ? error.message : String(error))
    process.exitCode = 1
  })
}
