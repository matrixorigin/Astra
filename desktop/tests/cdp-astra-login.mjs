import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import electron from 'electron'

const root = fileURLToPath(new URL('..', import.meta.url))
const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-login-connect-'))
const userData = path.join(temporary, 'user-data')
const stateRoot = path.join(temporary, 'local-state')
const workspace = path.join(temporary, 'workspace')
const loginState = path.join(temporary, 'login-state')
const loginBehavior = path.join(temporary, 'login-behavior')
const loginLog = path.join(temporary, 'login-log')
const evidence = path.join(root, 'test-evidence', 'astra-login')
await mkdir(userData, { recursive: true })
await mkdir(stateRoot, { recursive: true })
await mkdir(workspace, { recursive: true })
await mkdir(evidence, { recursive: true })
await writeFile(loginState, 'malformed')
await writeFile(loginBehavior, 'fail')
await writeFile(loginLog, '')
await writeFile(path.join(userData, 'workspace.json'), JSON.stringify({
  workspaces: [{ id: 'workspace', path: workspace, name: 'login-connect', available: true }],
  conversations: [],
  collaborationTasks: [],
  subagents: [],
  works: [],
  scheduledTasks: [],
  scheduledRuns: [],
  codexImport: null,
  fileAccessGuideCompleted: true,
  restrictWorkspaces: false,
  deletedConversationIds: [],
  settings: {
    model: 'old-model',
    permissionMode: 'prompt',
    activeWorkspaceId: 'workspace',
    activeConversationId: null,
    notificationsEnabled: false,
    notificationDoNotDisturb: true,
  },
}))

const portServer = createServer()
portServer.listen(0, '127.0.0.1')
await once(portServer, 'listening')
const address = portServer.address()
assert(address && typeof address === 'object')
const port = address.port
await new Promise((resolve) => portServer.close(resolve))

const child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
  cwd: root,
  detached: true,
  env: {
    ...process.env,
    ASTRA_DESKTOP_BIN: path.join(root, 'tests', 'fixtures', 'fake-login-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: stateRoot,
    CODEX_HOME: path.join(temporary, 'codex'),
    ASTRA_FAKE_LOGIN_STATE: loginState,
    ASTRA_FAKE_LOGIN_BEHAVIOR: loginBehavior,
    ASTRA_FAKE_LOGIN_LOG: loginLog,
    ASTRA_FAKE_LOGIN_DELAY_MS: '5000',
  },
  stdio: ['ignore', 'pipe', 'pipe'],
})
let processOutput = ''
child.stdout.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-12_000) })
child.stderr.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-12_000) })

let socket
try {
  let target
  for (let attempt = 0; attempt < 150 && !target; attempt += 1) {
    try {
      const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
    } catch {
      // Electron may still be starting.
    }
    if (!target) await new Promise((resolve) => setTimeout(resolve, 200))
  }
  assert(target, `Astra Desktop did not start.\n${processOutput}`)
  socket = new WebSocket(target.webSocketDebuggerUrl)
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
  const waitFor = async (expression, timeout = 30_000) => {
    const deadline = Date.now() + timeout
    while (!await evaluate(expression)) {
      if (Date.now() >= deadline) {
        const snapshot = await evaluate('window.astraDesktop?.getSnapshot().then(({ auth, models }) => ({ auth, models: models.map((model) => model.name) }))')
        const body = await evaluate('document.body.innerText')
        assert.fail(`Timed out waiting for: ${expression}\nSnapshot: ${JSON.stringify(snapshot)}\nBody: ${body}\n${processOutput}`)
      }
      await new Promise((resolve) => setTimeout(resolve, 150))
    }
  }
  const screenshot = async (name, width, height) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    await new Promise((resolve) => setTimeout(resolve, 250))
    const layout = await evaluate(`(() => {
      const alert = document.querySelector('.connection-alert')?.getBoundingClientRect()
      return {
        viewport: window.innerWidth,
        bodyWidth: document.body.scrollWidth,
        alertWithinViewport: !alert || (alert.left >= 0 && alert.right <= window.innerWidth),
      }
    })()`)
    assert(layout.bodyWidth <= layout.viewport, `Horizontal overflow in ${name}: ${JSON.stringify(layout)}`)
    assert(layout.alertWithinViewport, `Connection alert overflow in ${name}: ${JSON.stringify(layout)}`)
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
    return { name, ...layout }
  }
  const clickButton = async (text, drawer = false) => {
    const clicked = await evaluate(`(() => {
      const root = ${drawer ? "document.querySelector('.ant-drawer')" : 'document'}
      if (!root) return false
      const button = [...root.querySelectorAll('button')].find((item) => item.textContent.includes(${JSON.stringify(text)}))
      if (!button || button.disabled) return false
      button.click()
      return true
    })()`)
    assert(clicked, `Button not found or disabled: ${text}`)
  }
  const key = async (key, code, virtualKey) => {
    const nativeVirtualKeyCode = key === 'Enter' ? 36 : key === 'Escape' ? 53 : virtualKey
    const text = key === 'Enter' ? '\r' : undefined
    await send('Input.dispatchKeyEvent', { type: 'keyDown', key, code, text, unmodifiedText: text, windowsVirtualKeyCode: virtualKey, nativeVirtualKeyCode })
    await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: virtualKey, nativeVirtualKeyCode })
  }
  const scrollSettingsToConnection = async () => {
    await evaluate('document.querySelector(".ant-drawer-open .settings-connection")?.scrollIntoView({ block: "start" })')
    await new Promise((resolve) => setTimeout(resolve, 150))
  }
  const waitForLoginCount = async (expected) => {
    const deadline = Date.now() + 10_000
    while ((await readFile(loginLog, 'utf8')).trim().split('\n').filter(Boolean).length < expected) {
      assert(Date.now() < deadline, `Timed out waiting for ${expected} CLI login processes.\n${processOutput}`)
      await new Promise((resolve) => setTimeout(resolve, 100))
    }
  }

  await send('Runtime.enable')
  await send('Page.enable')
  await waitFor('Boolean(window.astraDesktop)')
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.astraPath.length > 0 && snapshot.auth.summary.includes("无法读取 Astra CLI 登录状态"))')
  const initial = await evaluate('window.astraDesktop.getSnapshot()')
  assert.equal(initial.auth.signedIn, false)
  assert.equal(initial.auth.loginState, 'idle')
  assert.equal(initial.models.length, 0)
  assert.equal(await evaluate('document.querySelector(".connection-alert")?.textContent.includes("登录并连接")'), true)
  const layouts = [
    await screenshot('signed-out-1440', 1440, 900),
    await screenshot('signed-out-390', 390, 844),
  ]
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await evaluate('window.astraDesktop.updateSettings({ themeMode: "dark" })')
  await waitFor('document.documentElement.dataset.themeMode === "dark"')
  layouts.push(await screenshot('signed-out-dark-1440', 1440, 900))
  await evaluate('window.astraDesktop.updateSettings({ themeMode: "light" })')
  await waitFor('document.documentElement.dataset.themeMode === "light"')

  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  assert.equal(await evaluate(`(() => {
    const button = [...document.querySelectorAll('.connection-alert button')].find((item) => item.textContent.includes('登录并连接'))
    if (!button) return false
    button.focus()
    return document.activeElement === button
  })()`), true)
  await key('Enter', 'Enter', 13)
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.auth.loginState === "error")')
  const failed = await evaluate('window.astraDesktop.getSnapshot()')
  assert.match(failed.auth.summary, /登录未完成.*请重试/)
  assert.ok(!failed.auth.summary.includes('模拟浏览器启动失败'))
  assert.equal((await readFile(loginLog, 'utf8')).trim().split('\n').length, 1)
  layouts.push(await screenshot('failed-1440', 1440, 900))

  await evaluate('document.querySelector(\'button[aria-label="设置"]\').focus()')
  await key('Enter', 'Enter', 13)
  await waitFor('Boolean(document.querySelector(".ant-drawer-open"))')
  await scrollSettingsToConnection()
  assert.equal(await evaluate('[...document.querySelectorAll(".ant-drawer button")].some((button) => button.textContent.includes("重新登录"))'), true)
  await writeFile(loginState, 'signed-out')
  await writeFile(loginBehavior, 'succeed')
  await clickButton('重新登录', true)
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.auth.loginState === "waiting")')
  await waitForLoginCount(2)
  await waitFor('[...document.querySelectorAll(".settings-connection button")].some((button) => button.textContent.includes("等待授权"))')
  const waitingControl = await evaluate(`(() => {
    const button = [...document.querySelectorAll('.settings-connection button')].find((item) => item.textContent.includes('等待授权'))
    return { loading: button.classList.contains('ant-btn-loading'), disabled: button.disabled }
  })()`)
  assert.equal(waitingControl.loading, true)
  assert.equal(waitingControl.disabled, true)
  await evaluate(`[...document.querySelectorAll('.settings-connection button')].find((item) => item.textContent.includes('等待授权')).click()`)
  await new Promise((resolve) => setTimeout(resolve, 150))
  assert.equal((await readFile(loginLog, 'utf8')).trim().split('\n').filter(Boolean).length, 2)
  await scrollSettingsToConnection()
  layouts.push(await screenshot('waiting-settings-1440', 1440, 900))
  layouts.push(await screenshot('waiting-settings-390', 390, 844))

  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.auth.signedIn && snapshot.models.some((model) => model.name === "login-test-model"))', 15_000)
  const connected = await evaluate('window.astraDesktop.getSnapshot()')
  assert.equal(connected.auth.loginState, 'idle')
  assert.deepEqual(connected.models.map((model) => model.name), ['login-test-model'])
  assert.equal(connected.settings.model, 'login-test-model')
  assert.equal(await evaluate('document.querySelector(".connection-alert") === null'), true)
  assert.equal(await evaluate('document.querySelector(".ant-drawer")?.textContent.includes("已登录 MOI")'), true)
  assert.equal(await evaluate('[...document.querySelectorAll(".ant-drawer button")].some((button) => button.textContent.includes("登录并连接") || button.textContent.includes("重新登录"))'), false)
  await scrollSettingsToConnection()
  layouts.push(await screenshot('connected-settings-1440', 1440, 900))
  await key('Escape', 'Escape', 27)
  await waitFor('!document.querySelector(".ant-drawer-open")')
  await new Promise((resolve) => setTimeout(resolve, 400))
  assert.equal(await evaluate('document.activeElement?.getAttribute("aria-label")'), '设置')
  layouts.push(await screenshot('connected-1440', 1440, 900))
  await waitFor('Boolean(document.querySelector(".composer-input"))')
  await evaluate(`(() => {
    const editor = document.querySelector('.composer-input')
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set.call(editor, '请回复登录检查结果')
    editor.dispatchEvent(new Event('input', { bubbles: true }))
  })()`)
  await waitFor('Boolean(document.querySelector(".composer-send:not([disabled])"))')
  await evaluate('document.querySelector(".composer-send").click()')
  await waitFor('document.querySelector(".assistant-message")?.textContent.includes("登录后首轮对话完成。")')
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.runningConversationIds.length === 0)')
  assert.deepEqual(errors, [])

  const result = {
    malformedStatusKeepsLoginAvailable: true,
    failureVisible: true,
    settingsRetry: true,
    automaticConnection: true,
    modelsRefreshed: true,
    firstTurnAfterLogin: true,
    keyboardAndFocus: true,
    darkTheme: true,
    waitingControl,
    duplicateLaunchPrevented: true,
    loginProcessCount: 2,
    layouts,
    rendererErrors: errors.length,
  }
  await writeFile(path.join(evidence, 'result.json'), `${JSON.stringify(result, null, 2)}\n`)
  console.log(JSON.stringify(result, null, 2))
} finally {
  socket?.close()
  if (child.exitCode === null && !child.signalCode) {
    const exited = once(child, 'exit')
    try { process.kill(-child.pid, 'SIGTERM') } catch { /* Already exited. */ }
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5_000))])
    if (child.exitCode === null && !child.signalCode) {
      try { process.kill(-child.pid, 'SIGKILL') } catch { /* Already exited. */ }
      await exited
    }
  }
  await rm(temporary, { recursive: true, force: true })
}
