import { mkdir, writeFile } from 'node:fs/promises'

const port = process.env.CDP_PORT || '9340'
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

async function waitFor(expression, timeout = 30_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 150))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}

function assert(value, message) {
  if (!value) throw new Error(message)
}

async function screenshot(name, width, height) {
  await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

await send('Runtime.enable')
await send('Page.enable')
await send('Page.bringToFront')
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
const apiContext = contexts.find((context) => context.isDefault)?.id
await evaluate('window.astraDesktop.newConversation()', apiContext)
await evaluate(`(() => {
  const input = document.querySelector('.composer-input');
  const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set;
  setter.call(input, '请启动两个子智能体验收内嵌工作过程');
  input.dispatchEvent(new Event('input', { bubbles: true }));
  document.querySelector('.composer-send').click();
})()`)

await waitFor('document.querySelectorAll(".subagent-step-container").length === 2')
await waitFor('document.querySelectorAll(".subagent-inline-scroll").length === 2')
await waitFor('[...document.querySelectorAll(".subagent-inline-content")].some((item) => item.textContent.trim().length > 0)')
let snapshot = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
const parentConversationId = snapshot.settings.activeConversationId
const activeSubagents = snapshot.subagents.filter((item) => item.parentId === parentConversationId)
assert(activeSubagents.length === 2, 'Send message created an extra empty subagent.')
assert(await evaluate('document.querySelector(".subagent-step-container").classList.contains("subagent-tone-0") && document.querySelectorAll(".subagent-step-container")[1].classList.contains("subagent-tone-1")'), 'Subagent colors are not distinct and stable.')
assert(!await evaluate('Boolean(document.querySelector(".subagent-panel"))'), 'The legacy side panel is still being used.')
await screenshot('subagent-inline-running-1440', 1440, 900)

await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const parentId = value.settings.activeConversationId;
  const statuses = value.subagents.filter((item) => item.parentId === parentId).map((item) => item.subagent.status).sort();
  return statuses.length === 2 && statuses[0] === 'completed' && statuses[1] === 'completed' && !value.runningConversationIds.includes(parentId);
})`, 120_000)
await waitFor('document.querySelectorAll(".subagent-inline-scroll").length === 0')
assert(await evaluate('[...document.querySelectorAll(".subagent-step")].every((button) => button.getAttribute("aria-expanded") === "false")'), 'All completed subagents should be collapsed.')
await evaluate('document.querySelector(".subagent-step-container").querySelector(".subagent-step").click()')
await waitFor('document.querySelector(".subagent-inline-content")?.textContent.trim().length > 0')
await screenshot('subagent-inline-completed-expanded-1440', 1440, 900)

await evaluate('document.querySelectorAll(".subagent-step-container")[1].querySelector(".subagent-step").click()')
await screenshot('subagent-inline-expanded-390', 390, 844)
const layout = await evaluate(`(() => {
  const items = [...document.querySelectorAll('.subagent-step-container')].map((item) => {
    const rect = item.getBoundingClientRect();
    return { left: rect.left, right: rect.right, width: rect.width };
  });
  const colors = [...document.querySelectorAll('.subagent-avatar')].map((item) => getComputedStyle(item).color);
  return { bodyWidth: document.body.scrollWidth, viewportWidth: innerWidth, items, colors };
})()`)
assert(layout.bodyWidth <= layout.viewportWidth, 'Horizontal overflow detected at 390px.')
assert(layout.items.every((item) => item.left >= 0 && item.right <= layout.viewportWidth), 'A subagent exceeds the narrow viewport.')
assert(new Set(layout.colors).size === 2, 'Subagent icons do not have distinct computed colors.')

await evaluate('document.querySelector(".run-steps-header").focus()')
await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9 })
await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9 })
assert(await evaluate('document.activeElement.classList.contains("subagent-step")'), 'Tab did not reach the subagent disclosure.')
await send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 36 })
await send('Input.dispatchKeyEvent', { type: 'char', key: 'Enter', code: 'Enter', text: '\r', unmodifiedText: '\r', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 36 })
await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 36 })
await waitFor('document.activeElement.getAttribute("aria-expanded") === "false"', 2_000)
await send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: ' ', code: 'Space', windowsVirtualKeyCode: 32, nativeVirtualKeyCode: 49 })
await send('Input.dispatchKeyEvent', { type: 'char', key: ' ', code: 'Space', text: ' ', unmodifiedText: ' ', windowsVirtualKeyCode: 32, nativeVirtualKeyCode: 49 })
await send('Input.dispatchKeyEvent', { type: 'keyUp', key: ' ', code: 'Space', windowsVirtualKeyCode: 32, nativeVirtualKeyCode: 49 })
await waitFor('document.activeElement.getAttribute("aria-expanded") === "true"', 2_000)

await evaluate('window.astraDesktop.newConversation()', apiContext)
await evaluate(`(() => {
  const input = document.querySelector('.composer-input');
  const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set;
  setter.call(input, '启动子智能体后中途停止');
  input.dispatchEvent(new Event('input', { bubbles: true }));
  document.querySelector('.composer-send').click();
})()`)
await waitFor('document.querySelectorAll(".subagent-inline-scroll").length >= 1')
await evaluate('document.querySelector(".composer-stop").click()')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const parentId = value.settings.activeConversationId;
  const children = value.subagents.filter((item) => item.parentId === parentId);
  return !value.runningConversationIds.includes(parentId) && children.length >= 1 && children.every((item) => item.subagent.status === 'stopped');
})`)
await waitFor('document.querySelectorAll(".subagent-inline-scroll").length === 0')
await evaluate('document.querySelector(".subagent-step-container").querySelector(".subagent-step").click()')
await waitFor('Boolean(document.querySelector(".subagent-inline-error")?.textContent.trim())')
assert(await evaluate('document.querySelector(".subagent-step-state").textContent.includes("已停止")'), 'Stopped status is not readable.')
await screenshot('subagent-inline-stopped-390', 390, 844)
assert(errors.length === 0, `Renderer errors: ${JSON.stringify(errors)}`)

const result = {
  subagentCount: activeSubagents.length,
  runningExpanded: 2,
  completedCollapsed: true,
  manualReopen: true,
  communicationDidNotSpawn: true,
  keyboardToggle: true,
  stoppedCollapsedWithError: true,
  layout,
  errors,
}
await writeFile(new URL('../test-evidence/subagent-inline-result.json', import.meta.url), `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
