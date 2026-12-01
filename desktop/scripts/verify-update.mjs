import { execFile } from 'node:child_process'
import { createReadStream } from 'node:fs'
import { mkdir, readdir, realpath, stat, writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import net from 'node:net'
import path from 'node:path'
import { promisify } from 'node:util'
import { Transform } from 'node:stream'
import { installedProcessPattern } from './release-utils.mjs'

const execute = promisify(execFile)
const appPathInput = process.env.ASTRA_UPDATE_APP_PATH
const feedDir = process.env.ASTRA_UPDATE_FEED_DIR
const expectedVersion = process.env.ASTRA_UPDATE_EXPECTED_VERSION
const acceptanceRoot = process.env.ASTRA_UPDATE_ACCEPTANCE_ROOT
if (!appPathInput || !feedDir || !expectedVersion || !acceptanceRoot) {
  throw new Error('ASTRA_UPDATE_APP_PATH, ASTRA_UPDATE_FEED_DIR, ASTRA_UPDATE_EXPECTED_VERSION and ASTRA_UPDATE_ACCEPTANCE_ROOT are required.')
}
const appPath = await realpath(appPathInput)

const evidenceDir = path.join(acceptanceRoot, 'evidence')
const stateDir = path.join(acceptanceRoot, 'state')
const electronDir = path.join(acceptanceRoot, 'electron')
const homeDir = path.join(acceptanceRoot, 'home')
await mkdir(evidenceDir, { recursive: true })
await mkdir(stateDir, { recursive: true })
await mkdir(electronDir, { recursive: true })
await mkdir(homeDir, { recursive: true })

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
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
  if (!port) throw new Error('无法分配验收端口。')
  return port
}

async function appPids() {
  try {
    const { stdout } = await execute('pgrep', ['-f', installedProcessPattern(appPath)])
    const pids = stdout.trim().split(/\r?\n/).filter(Boolean).map(Number)
    const commands = await Promise.all(pids.map(async (pid) => {
      try {
        const { stdout: command } = await execute('ps', ['-p', String(pid), '-o', 'command='])
        return command
      } catch {
        return ''
      }
    }))
    return pids.filter((_pid, index) => !commands[index].includes('update-restart.mjs'))
  } catch {
    return []
  }
}

let corruptUpdate = true
const requests = []
const server = createServer(async (request, response) => {
  try {
    if (!['GET', 'HEAD'].includes(request.method || '')) {
      response.writeHead(405).end()
      return
    }
    const pathname = decodeURIComponent(new URL(request.url || '/', 'http://127.0.0.1').pathname)
    const filePath = path.resolve(feedDir, pathname.replace(/^\/+/, ''))
    if (filePath !== path.resolve(feedDir) && !filePath.startsWith(`${path.resolve(feedDir)}${path.sep}`)) {
      response.writeHead(403).end()
      return
    }
    const details = await stat(filePath)
    if (!details.isFile()) {
      response.writeHead(404).end()
      return
    }
    requests.push({ method: request.method, file: path.relative(feedDir, filePath) })
    response.writeHead(200, { 'Content-Length': details.size, 'Content-Type': filePath.endsWith('.yml') ? 'text/yaml' : 'application/octet-stream' })
    if (request.method === 'HEAD') {
      response.end()
      return
    }
    let stream = createReadStream(filePath)
    if (corruptUpdate && filePath.endsWith('.zip')) {
      let changed = false
      stream = stream.pipe(new Transform({
        transform(chunk, _encoding, callback) {
          if (!changed && chunk.length > 0) {
            chunk[0] ^= 0xff
            changed = true
          }
          callback(null, chunk)
        },
      }))
    }
    stream.pipe(response)
  } catch {
    requests.push({ method: request.method, file: request.url, status: 404 })
    response.writeHead(404).end()
  }
})
await new Promise((resolve, reject) => {
  server.listen(0, '127.0.0.1', resolve)
  server.once('error', reject)
})
const serverPort = server.address().port
const feedUrl = `http://127.0.0.1:${serverPort}`
const debuggingPort = await freePort()
let socket

async function targets() {
  return fetch(`http://127.0.0.1:${debuggingPort}/json/list`).then((response) => response.json())
}

async function waitForTarget(previousId = '') {
  for (let attempt = 0; attempt < 480; attempt++) {
    try {
      const target = (await targets()).find((item) => item.type === 'page' && item.title === 'Astra Desktop' && item.id !== previousId)
      if (target) return target
    } catch {
      // The old renderer may be gone before the updater relaunches it.
    }
    await delay(250)
  }
  throw new Error('Astra Desktop 渲染进程未在预期时间内启动。')
}

async function connect(target) {
  socket = new WebSocket(target.webSocketDebuggerUrl)
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true })
    socket.addEventListener('error', reject, { once: true })
  })
  let nextId = 1
  const pending = new Map()
  socket.addEventListener('message', (event) => {
    const frame = JSON.parse(String(event.data))
    if (frame.id && pending.has(frame.id)) {
      const { resolve, reject } = pending.get(frame.id)
      pending.delete(frame.id)
      frame.error ? reject(new Error(JSON.stringify(frame.error))) : resolve(frame.result)
    }
  })
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = nextId++
    pending.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
  const evaluate = async (expression) => {
    const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
    return result.result.value
  }
  const waitFor = async (expression, message, timeout = 120_000) => {
    const deadline = Date.now() + timeout
    while (Date.now() < deadline) {
      if (await evaluate(expression)) return
      await delay(200)
    }
    throw new Error(message)
  }
  const screenshot = async (name, width, height) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    await delay(300)
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidenceDir, `${name}.png`), Buffer.from(result.data, 'base64'))
  }
  const clickButton = async (text) => {
    await waitFor(`[...document.querySelectorAll('.update-settings button')].some((button) => button.textContent.trim() === ${JSON.stringify(text)} && !button.disabled)`, `按钮不可用：${text}`)
    await evaluate(`(() => {
      const button = [...document.querySelectorAll('.update-settings button')].find((item) => item.textContent.trim() === ${JSON.stringify(text)})
      button.click()
    })()`)
  }
  await send('Runtime.enable')
  await send('Page.enable')
  return { evaluate, waitFor, screenshot, send, clickButton }
}

async function quitAcceptanceApp() {
  for (const pid of await appPids()) {
    try {
      process.kill(pid, 'SIGTERM')
    } catch (error) {
      if (error.code !== 'ESRCH') throw error
    }
  }
  for (let attempt = 0; attempt < 80; attempt++) {
    if ((await appPids()).length === 0) return
    await delay(250)
  }
}

async function waitForInstallerCleanup() {
  for (let attempt = 0; attempt < 480; attempt++) {
    const entries = await readdir(path.dirname(appPath))
    if (!entries.some((entry) => entry.startsWith('.astra-desktop-update-') || entry.startsWith('Astra Desktop.app.backup-'))) return
    await delay(250)
  }
  throw new Error('更新安装器未清理临时目录或旧版本备份。')
}

try {
  if ((await appPids()).length > 0) throw new Error('验收应用已有实例在运行，已停止以避免覆盖。')
  await execute('open', ['-n', '-a', appPath,
    '--env', `HOME=${homeDir}`,
    '--env', `ASTRA_LOCAL_STATE_ROOT=${stateDir}`,
    '--env', `ASTRA_DESKTOP_UPDATE_FEED_URL=${feedUrl}`,
    '--args', `--remote-debugging-port=${debuggingPort}`, `--user-data-dir=${electronDir}`,
  ])
  const initialTarget = await waitForTarget()
  let client = await connect(initialTarget)
  await client.waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)', '工作台未加载。')
  const initial = await client.evaluate('window.astraDesktop.getSnapshot().then((snapshot) => ({ build: snapshot.build, update: snapshot.update }))')
  if (initial.build.appVersion === expectedVersion) throw new Error('验收基线版本不能与目标版本相同。')
  await client.waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update?.phase === 'available' && snapshot.update?.availableVersion === ${JSON.stringify(expectedVersion)})`, '启动时自动检查未发现目标版本。')
  const afterAutoCheck = await client.evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update)')
  if (requests.some((request) => request.file.endsWith('.zip'))) throw new Error('启动检查阶段发生了自动下载。')

  await client.evaluate(`(() => {
    const button = document.querySelector('button[aria-label="设置"]')
    button.click()
    window.__updateAcceptancePhases = []
    window.astraDesktop.onUpdateState((state) => window.__updateAcceptancePhases.push(state))
  })()`)
  await client.waitFor('Boolean(document.querySelector(".update-settings"))', '设置页更新区域未加载。')
  await client.evaluate('document.querySelector(".update-settings").scrollIntoView({ block: "center" })')
  await client.screenshot('update-available-1440', 1440, 900)
  await client.screenshot('update-available-390', 390, 844)
  const narrow = await client.evaluate(`(() => {
    const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect()
    return { viewport: innerWidth, rootWidth: document.documentElement.scrollWidth, left: drawer.left, right: drawer.right }
  })()`)
  if (narrow.viewport !== 390 || narrow.rootWidth !== 390 || narrow.left < 0 || narrow.right > 390) throw new Error(`窄屏更新区域越界：${JSON.stringify(narrow)}`)

  await client.clickButton('下载更新')
  await client.waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update?.phase === "error")', '损坏更新包未被拒绝。')
  const checksumFailure = await client.evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update)')
  if (!checksumFailure.availableVersion || checksumFailure.canInstall) throw new Error('校验失败后仍进入可安装状态。')
  if (!requests.some((request) => request.file.endsWith('.zip'))) throw new Error('更新包尚未下载，不能视为完整性校验失败。')
  await client.screenshot('update-checksum-error', 1440, 900)

  corruptUpdate = false
  await client.evaluate('window.__updateAcceptancePhases = []')
  await client.clickButton('重试下载')
  await client.waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update?.phase === "downloaded")', '修复更新源后重试下载未完成。')
  const update = await client.evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update)')
  const phases = await client.evaluate('window.__updateAcceptancePhases')
  if (!update.canInstall || !phases.some((state) => state.phase === 'downloading' && state.progress?.percent > 0)) throw new Error('未观察到下载进度或可安装状态。')
  if (!requests.some((request) => request.file.endsWith('.zip'))) throw new Error('更新服务器未收到 ZIP 请求。')
  await client.screenshot('update-downloaded-1440', 1440, 900)

  await client.clickButton('安装并重启')
  await client.waitFor(`(() => { const popup = document.querySelector('.ant-popconfirm'); return Boolean(popup && getComputedStyle(popup).display !== 'none') })()`, '安装确认框未出现。')
  await client.screenshot('update-install-confirm', 1440, 900)
  await client.send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
  await client.send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
  await client.waitFor(`(() => { const popup = document.querySelector('.ant-popconfirm'); return Boolean(!popup || getComputedStyle(popup).display === 'none') })() && window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update?.phase === "downloaded")`, '取消安装后状态发生变化。')

  await client.clickButton('安装并重启')
  await client.waitFor(`[...document.querySelectorAll('.ant-popconfirm button')].some((button) => button.textContent.trim() === '安装并重启' && button.offsetWidth > 0)`, '安装确认框未再次出现。')
  await client.evaluate(`(() => [...document.querySelectorAll('.ant-popconfirm button')].find((button) => button.textContent.trim() === '安装并重启').click())()`)
  socket?.close()
  const restartedTarget = await waitForTarget(initialTarget.id)
  client = await connect(restartedTarget)
  await client.waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)', '升级后的工作台未加载。')
  const restarted = await client.evaluate('window.astraDesktop.getSnapshot().then((snapshot) => ({ build: snapshot.build, update: snapshot.update }))')
  if (restarted.build.appVersion !== expectedVersion) throw new Error(`重启版本不正确：${restarted.build.appVersion}`)
  await client.waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update?.phase === "up-to-date")', '重启后未继承更新源或未恢复为最新版本。')
  const pids = await appPids()
  if (pids.length !== 1) throw new Error(`升级后验收实例数量异常：${pids.length}`)
  const { stdout: command } = await execute('ps', ['-p', String(pids[0]), '-o', 'command='])
  if (!command.includes(`--user-data-dir=${electronDir}`) || !command.includes(`--remote-debugging-port=${debuggingPort}`)) throw new Error('升级重启未保留隔离目录和验收端口参数。')
  await client.evaluate('document.querySelector(\'button[aria-label="设置"]\').click()')
  await client.waitFor('Boolean(document.querySelector(".update-settings"))', '升级后设置页更新区域未加载。')
  await client.evaluate('document.querySelector(".update-settings").scrollIntoView({ block: "center" })')
  await client.screenshot('update-restarted-1440', 1440, 900)
  await waitForInstallerCleanup()

  await quitAcceptanceApp()
  await execute('open', ['-n', '-a', appPath,
    '--env', `HOME=${homeDir}`,
    '--env', `ASTRA_LOCAL_STATE_ROOT=${stateDir}`,
    '--args', `--remote-debugging-port=${debuggingPort}`, `--user-data-dir=${electronDir}`,
  ])
  const unconfiguredTarget = await waitForTarget(restartedTarget.id)
  client = await connect(unconfiguredTarget)
  await client.waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.update?.phase === "unconfigured")', '无更新源时未显示未配置状态。')
  await client.evaluate('document.querySelector(\'button[aria-label="设置"]\').click()')
  await client.waitFor('Boolean(document.querySelector(".update-settings"))', '未配置状态的设置页未加载。')
  await client.evaluate('document.querySelector(".update-settings").scrollIntoView({ block: "center" })')
  await client.screenshot('update-unconfigured-1440', 1440, 900)

  const result = {
    verified: true,
    baselineVersion: initial.build.appVersion,
    expectedVersion,
    restartedVersion: restarted.build.appVersion,
    startupCheck: afterAutoCheck.phase,
    automaticDownload: false,
    checksumFailure: checksumFailure.error,
    retrySucceeded: update.phase === 'downloaded',
    observedDownloadProgress: true,
    installConfirmationCanceled: true,
    installerCleanupVerified: true,
    restartPreservedLaunchArgs: true,
    unconfiguredStateVerified: true,
    requests,
    narrow,
  }
  await writeFile(path.join(evidenceDir, 'result.json'), `${JSON.stringify(result, null, 2)}\n`)
  console.log(JSON.stringify(result, null, 2))
} finally {
  socket?.close()
  await quitAcceptanceApp().catch(() => undefined)
  await new Promise((resolve) => server.close(resolve))
}
