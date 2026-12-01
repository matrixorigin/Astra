import { access, constants, mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { assertRuntimeBuild } from './release-utils.mjs'

const port = process.env.ASTRA_VERIFY_PORT
const manifestPath = process.env.ASTRA_VERIFY_MANIFEST
if (!port || !manifestPath) throw new Error('ASTRA_VERIFY_PORT and ASTRA_VERIFY_MANIFEST are required.')
const manifest = JSON.parse(await readFile(manifestPath, 'utf8'))
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const evidenceDir = path.join(repoRoot, 'release', 'verification')
const installedAppPath = process.env.ASTRA_INSTALL_PATH || '/Applications/Astra Desktop.app'
const speechHelperBundlePath = path.join(installedAppPath, 'Contents', 'Resources', 'app.asar.unpacked', 'out', 'main', 'astra-speech.app')
const speechHelperPath = path.join(speechHelperBundlePath, 'Contents', 'MacOS', 'astra-speech')
const speechHelperInfoPath = path.join(speechHelperBundlePath, 'Contents', 'Info.plist')
const updateConfigPath = path.join(installedAppPath, 'Contents', 'Resources', 'app-update.yml')
const updateConfig = await readFile(updateConfigPath, 'utf8')
if (!updateConfig.includes('provider: generic') || !updateConfig.includes('updaterCacheDirName:')) {
  throw new Error('安装版缺少有效的通用更新器配置。')
}
await access(speechHelperPath, constants.X_OK).catch(() => { throw new Error(`安装版缺少可执行的语音助手：${speechHelperPath}`) })
const speechHelperInfo = await readFile(speechHelperInfoPath, 'utf8')
for (const key of ['NSMicrophoneUsageDescription', 'NSSpeechRecognitionUsageDescription']) {
  if (!speechHelperInfo.includes(`<key>${key}</key>`)) throw new Error(`语音助手缺少权限用途说明：${key}`)
}
await mkdir(evidenceDir, { recursive: true })

async function delay(ms) {
  await new Promise((resolve) => setTimeout(resolve, ms))
}

async function targetForInstalledApp() {
  let lastError
  for (let attempt = 0; attempt < 120; attempt++) {
    try {
      const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      const target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
      if (target) return target
    } catch (error) {
      lastError = error
    }
    await delay(250)
  }
  throw lastError || new Error('安装版渲染进程未在预期时间内启动。')
}

const target = await targetForInstalledApp()
const socket = new WebSocket(target.webSocketDebuggerUrl)
await new Promise((resolve, reject) => {
  socket.addEventListener('open', resolve, { once: true })
  socket.addEventListener('error', reject, { once: true })
})

let nextId = 1
const pending = new Map()
const errors = []
socket.addEventListener('message', (event) => {
  const frame = JSON.parse(String(event.data))
  if (frame.id && pending.has(frame.id)) {
    const { resolve, reject } = pending.get(frame.id)
    pending.delete(frame.id)
    frame.error ? reject(new Error(JSON.stringify(frame.error))) : resolve(frame.result)
  }
  if (frame.method === 'Runtime.exceptionThrown') errors.push(frame.params)
  if (frame.method === 'Runtime.consoleAPICalled' && frame.params.type === 'error') errors.push(frame.params)
})

function send(method, params = {}) {
  const id = nextId++
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
}

async function evaluate(expression) {
  const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
  if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
  return result.result.value
}

async function waitFor(expression, message) {
  for (let attempt = 0; attempt < 120; attempt++) {
    if (await evaluate(expression)) return
    await delay(250)
  }
  throw new Error(message || `等待超时：${expression}`)
}

async function screenshot(name, width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await delay(250)
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidenceDir, `${name}.png`), Buffer.from(result.data, 'base64'))
}

try {
  await send('Runtime.enable')
  await send('Page.enable')
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'light' }] })
  await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)', '安装版工作台未加载。')
  const runtime = await evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.build)')
  assertRuntimeBuild(manifest, runtime)
  if (process.env.ASTRA_VERIFY_FORCE_FAILURE === '1') throw new Error('安装回滚验收：强制运行核验失败。')

  await evaluate(`(() => {
    const button = document.querySelector('button[aria-label="设置"]')
    button.focus()
    button.click()
  })()`)
  await waitFor('Boolean(document.querySelector(".ant-drawer-open .settings-version-button"))', '设置抽屉未打开。')
  await evaluate('document.querySelector(".settings-version-button").scrollIntoView({ block: "center" })')
  const settingsText = await evaluate('document.querySelector(".settings-version-button").textContent')
  const expectedText = `桌面版 ${manifest.version} · ${manifest.commit.short}`
  if (!settingsText.includes(expectedText)) throw new Error(`设置页未显示预期构建信息：${expectedText}`)
  await screenshot('settings-1440', 1440, 900)

  await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: false })
  await waitFor(`(() => {
    const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect()
    return Math.abs(drawer.left) < 0.5 && Math.abs(drawer.right - 390) < 0.5
  })()`, '窄屏设置抽屉未完成展开。')
  await screenshot('settings-390', 390, 844)
  const narrow = await evaluate(`(() => {
    const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect()
    return { viewport: window.innerWidth, rootWidth: document.documentElement.scrollWidth, drawerLeft: drawer.left, drawerRight: drawer.right }
  })()`)
  if (narrow.viewport !== 390 || narrow.rootWidth !== 390 || narrow.drawerLeft < 0 || narrow.drawerRight > 390) {
    throw new Error(`窄屏设置页布局越界：${JSON.stringify(narrow)}`)
  }
  if (errors.length > 0) throw new Error(`安装版渲染错误：${JSON.stringify(errors)}`)

  const result = { runtime, expectedText, narrow, speechHelperPath, speechHelperInfoPath, updateConfigPath, settingsVisible: true, errors }
  await writeFile(path.join(evidenceDir, 'runtime.json'), `${JSON.stringify(result, null, 2)}\n`, 'utf8')
  console.log(JSON.stringify(result, null, 2))
} finally {
  socket.close()
}
