import { mkdir, writeFile } from 'node:fs/promises'

const port = process.env.ASTRA_DESKTOP_CDP_PORT || '9223'
const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
const target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
if (!target) throw new Error('Astra Electron renderer not found.')

const socket = new WebSocket(target.webSocketDebuggerUrl)
await new Promise((resolve, reject) => {
  socket.addEventListener('open', resolve, { once: true })
  socket.addEventListener('error', reject, { once: true })
})
let nextId = 1
const pending = new Map()
const errors = []
const contexts = []
socket.addEventListener('message', (event) => {
  const frame = JSON.parse(String(event.data))
  if (frame.method === 'Runtime.executionContextCreated') contexts.push(frame.params.context)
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
async function evaluate(expression, contextId) {
  const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true, ...(contextId ? { contextId } : {}) })
  if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
  return result.result.value
}
async function waitFor(expression, timeout = 20_000, contextId) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression, contextId)) return
    await new Promise((resolve) => setTimeout(resolve, 250))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}
async function screenshot(name) {
  const parsed = name.match(/(?<width>1440|390)x(?<height>900|844)/)
  if (parsed) {
    await send('Emulation.setDeviceMetricsOverride', {
      width: Number(parsed.groups.width),
      height: Number(parsed.groups.height),
      deviceScaleFactor: 1,
      mobile: false,
    })
  }
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}
async function setInput(selector, value) {
  await evaluate(`(() => {
    const input = document.querySelector(${JSON.stringify(selector)});
    if (!input) throw new Error('Input not found: ${selector}');
    const setter = Object.getOwnPropertyDescriptor(input.constructor.prototype, 'value').set;
    setter.call(input, ${JSON.stringify(value)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
}
async function click(selector) {
  await evaluate(`(() => {
    const element = document.querySelector(${JSON.stringify(selector)});
    if (!element) throw new Error('Button not found: ${selector}');
    element.click();
  })()`)
}
async function pressKey(key, code, keyCode, modifiers = 0) {
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode, modifiers })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode, modifiers })
}

await send('Runtime.enable')
await send('Page.enable')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
const apiContext = contexts.find((context) => context.isDefault)?.id
await screenshot('session-efficiency-1440x900-start')
const snapshot = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
const active = snapshot.conversations.find((item) => item.id === snapshot.settings.activeConversationId)
if (!active || active.messages.length < 2) throw new Error('The isolated visual conversation did not load.')

await setInput('.conversation-search input', 'idempotency')
await waitFor('document.querySelector(".conversation-list")?.textContent.includes("Deployment runbook")')
if (!await evaluate('document.querySelector(".conversation-list")?.textContent.includes("Beta project")')) {
  throw new Error('Cross-workspace search did not label the matched workspace.')
}
await screenshot('session-efficiency-1440x900-cross-workspace-search')
await setInput('.conversation-search input', '')
await waitFor('!document.querySelector(".conversation-list")?.textContent.includes("Deployment runbook")')

await click('.header-actions button[aria-label="打开命令面板"]')
await waitFor('Boolean(document.querySelector(".ant-modal.command-palette"))')
await setInput('.command-palette input', '审查改动')
await waitFor('document.querySelector(".command-palette-list")?.textContent.includes("审查改动")')
await click('.command-palette input')
await screenshot('session-efficiency-1440x900-command-palette')
await pressKey('Enter', 'Enter', 13)
await waitFor('document.querySelector(".composer-input")?.value.includes("检查当前 Git 改动")')
await waitFor('!document.querySelector(".ant-modal.command-palette")')

await setInput('.composer-input', '/rev')
await waitFor('Boolean(document.querySelector(".slash-menu"))')
if (!await evaluate('document.querySelector(".slash-menu")?.textContent.includes("/review") && document.querySelector(".slash-menu")?.textContent.includes("审查改动")')) {
  throw new Error('Slash template menu did not filter correctly.')
}
await screenshot('session-efficiency-1440x900-slash-template')
await click('.slash-menu button.active')
await waitFor('document.querySelector(".composer-input")?.value.includes("检查当前 Git 改动")')

await waitFor("Boolean(document.querySelector('.assistant-message-actions button[aria-label=\"重新生成\"]'))")
await waitFor("Boolean(document.querySelector('.assistant-message-actions button[aria-label=\"从此回答创建分支\"]'))")
await click('.user-message-actions button[aria-label="编辑并重发"]')
await waitFor('Boolean(document.querySelector(".ant-modal")) && document.body.textContent.includes("编辑并重发消息")')
await screenshot('session-efficiency-1440x900-edit-resend')
await evaluate(`(() => {
  const cancel = [...document.querySelectorAll('.ant-modal button')].find((button) => button.textContent.replace(/\\s+/g, '') === '取消');
  if (!cancel) throw new Error('Cancel button not found.');
  cancel.click();
})()`)
await waitFor('!document.querySelector(".ant-modal")')

await click('.header-actions button[aria-label="导出会话"]')
await waitFor('document.body.textContent.includes("导出为 Markdown") && document.body.textContent.includes("导出为 JSON")')
await screenshot('session-efficiency-1440x900-export-menu')
await pressKey('Escape', 'Escape', 27)

await screenshot('session-efficiency-390x844-mobile')
const result = {
  activeConversation: active.title,
  bodyWidth: await evaluate('document.body.scrollWidth'),
  viewportWidth: await evaluate('window.innerWidth'),
  crossWorkspaceSearch: true,
  commandPalette: true,
  slashTemplate: true,
  editResendDialog: true,
  branchButton: true,
  regenerateButton: true,
  exportMenu: true,
  errors,
}
if (result.bodyWidth > result.viewportWidth) throw new Error('Visual run has unexpected horizontal overflow.')
await writeFile(new URL('../test-evidence/session-efficiency-result.json', import.meta.url), `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
