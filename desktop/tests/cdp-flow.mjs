import { writeFile } from 'node:fs/promises'
import { basename } from 'node:path'
import { fileURLToPath } from 'node:url'

const targets = await fetch('http://127.0.0.1:9222/json/list').then((response) => response.json())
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
async function waitFor(expression, timeout = 90_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 400))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}
async function screenshot(name, width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}
async function setDraft(text) {
  await evaluate(`(() => {
    const input = document.querySelector('.composer-input');
    const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set;
    setter.call(input, ${JSON.stringify(text)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
  await waitFor('Boolean(document.querySelector(".composer-input").value)')
}
async function clickText(selector, text) {
  await evaluate(`(() => {
    const element = [...document.querySelectorAll(${JSON.stringify(selector)})].find((item) => item.textContent.includes(${JSON.stringify(text)}));
    if (!element) throw new Error('Button not found: ' + ${JSON.stringify(text)});
    element.click();
  })()`)
}
async function api(call, contextId) {
  return evaluate(call, contextId)
}

await send('Runtime.enable')
await send('Page.enable')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
await evaluate(`(() => {
  const close = [...document.querySelectorAll('.ant-modal-close')].find((item) => item.getBoundingClientRect().width > 0);
  close?.click();
})()`)
await waitFor('![...document.querySelectorAll(".ant-modal")].some((item) => item.getBoundingClientRect().width > 0)')
await evaluate(`(() => {
  const close = document.querySelector('.ant-drawer-open .ant-drawer-close');
  close?.click();
})()`)
await waitFor('!document.querySelector(".ant-drawer-open")')
const apiContext = contexts.find((context) => context.isDefault)?.id
if (process.env.INSPECT_ONLY) {
  const current = await api('window.astraDesktop.getSnapshot()', apiContext)
  const active = current.conversations.find((item) => item.id === current.settings.activeConversationId)
  console.log(JSON.stringify({ body: await evaluate('document.body.innerText'), messages: active?.messages, errors }, null, 2))
  socket.close()
  process.exit(0)
}
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
const workspacePath = process.env.ASTRA_DESKTOP_TEST_WORKSPACE || fileURLToPath(new URL("..", import.meta.url))
const workspace = await api(`window.astraDesktop.addWorkspace(${JSON.stringify(workspacePath)})`, apiContext)
await api(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`, apiContext)
const conversation = await api('window.astraDesktop.newConversation()', apiContext)
await api('window.astraDesktop.updateSettings({ permissionMode: "prompt" })', apiContext)
await waitFor(`document.querySelector(".header-subtitle")?.textContent.includes(${JSON.stringify(basename(workspacePath))})`)
await screenshot('desktop-1440-empty', 1440, 900)

if (!process.env.APPROVAL_ONLY) {
  await setDraft('请只回复：桌面连接成功。不要使用任何工具。')
  await evaluate('document.querySelector(".composer-send").click()')
  await waitFor('document.querySelector(".assistant-message .markdown-body")?.textContent.includes("桌面连接成功")', 120_000)
  await waitFor('!document.querySelector(".composer-toolbar .ant-btn-danger")')
  await screenshot('desktop-1440-chat', 1440, 900)
}

await setDraft('请调用 bash 工具执行一次 pwd，然后告诉我当前工作目录。不要修改任何文件，也不要执行其他命令。')
await evaluate('document.querySelector(".composer-send").click()')
await waitFor(`Boolean(document.querySelector(".approval-card")) || window.astraDesktop.getSnapshot().then((value) => {
  const current = value.conversations.find((item) => item.id === ${JSON.stringify(conversation.id)});
  return !value.runningConversationIds.includes(${JSON.stringify(conversation.id)}) && (current?.messages.length || 0) >= 4;
})`, 120_000).catch(async (error) => {
  console.log(JSON.stringify({ body: await evaluate('document.body.innerText'), errors }, null, 2))
  await screenshot('desktop-approval-timeout', 1440, 900)
  throw error
})
if (await evaluate('Boolean(document.querySelector(".approval-card"))')) {
  await screenshot('desktop-1440-approval', 1440, 900)
  for (let index = 0; index < 3; index++) {
    if (!await evaluate('Boolean(document.querySelector(".approval-card"))')) break
    await clickText('.approval-actions button', '仅允许本次')
    await waitFor('!document.querySelector(".approval-card") || document.querySelector(".approval-card")?.textContent !== document.querySelector(".approval-card")?.textContent', 10_000).catch(() => {})
    await new Promise((resolve) => setTimeout(resolve, 800))
  }
}
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const current = value.conversations.find((item) => item.id === ${JSON.stringify(conversation.id)});
  return !value.runningConversationIds.includes(${JSON.stringify(conversation.id)}) && (current?.messages.length || 0) >= 4;
})`, 120_000)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => !value.runningConversationIds.includes(${JSON.stringify(conversation.id)}))`, 120_000)
await screenshot('desktop-1440-tools', 1440, 900)

await evaluate('document.querySelector(\'button[aria-label="设置"]\').click()')
await waitFor('Boolean(document.querySelector(".ant-drawer-open .appearance-preset-setting"))')
await screenshot('desktop-1440-settings', 1440, 900)
await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
await waitFor('!document.querySelector(".ant-drawer-open")')

await screenshot('desktop-390-chat', 390, 844)
await clickText('.mobile-menu', '')
await waitFor('Boolean(document.querySelector(".ant-drawer-open .workspace-group-list"))')
await screenshot('desktop-390-navigation', 390, 844)

const snapshot = await api('window.astraDesktop.getSnapshot()', apiContext)
const result = {
  signedIn: snapshot.auth.signedIn,
  version: snapshot.astraVersion,
  modelCount: snapshot.models.length,
  activeWorkspace: snapshot.workspaces.find((item) => item.id === snapshot.settings.activeWorkspaceId)?.name,
  conversationCount: snapshot.conversations.length,
  messageCount: snapshot.conversations.find((item) => item.id === snapshot.settings.activeConversationId)?.messages.length,
  toolCount: snapshot.conversations.find((item) => item.id === snapshot.settings.activeConversationId)?.messages.flatMap((item) => item.tools).length,
  bodyWidth: await evaluate('document.body.scrollWidth'),
  viewportWidth: await evaluate('window.innerWidth'),
  errors,
}
await writeFile(new URL('../test-evidence/result.json', import.meta.url), `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
