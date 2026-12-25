import { mkdir, writeFile } from 'node:fs/promises'

const port = process.env.CDP_PORT || '9332'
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

async function snapshot(contextId) {
  return evaluate('window.astraDesktop.getSnapshot()', contextId)
}

async function screenshot(name, width, height) {
  await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

async function click(selector) {
  await evaluate(`(() => {
    const element = document.querySelector(${JSON.stringify(selector)});
    if (!element) throw new Error('Element not found: ' + ${JSON.stringify(selector)});
    element.click();
  })()`)
}

async function runPrompt(text, conversationId, contextId) {
  const before = await snapshot(contextId)
  const beforeCount = before.conversations.find((item) => item.id === conversationId)?.messages.length || 0
  await evaluate(`(() => {
    const input = document.querySelector('.composer-input');
    const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set;
    setter.call(input, ${JSON.stringify(text)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
    document.querySelector('.composer-send').click();
  })()`)
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
    const current = value.conversations.find((item) => item.id === ${JSON.stringify(conversationId)});
    return !value.runningConversationIds.includes(${JSON.stringify(conversationId)}) && current?.messages.length >= ${beforeCount + 2};
  })`, 90_000)
}

await send('Runtime.enable')
await send('Page.enable')
await send('Page.bringToFront')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
const apiContext = contexts.find((context) => context.isDefault)?.id
if (process.env.DEBUG_ONLY) {
  if (process.env.DOM_COMPACT) {
    await evaluate('[...document.querySelectorAll(".context-drawer button")].find((button) => button.textContent.includes("手动压缩上下文") && button.getBoundingClientRect().width > 0).click()')
    await new Promise((resolve) => setTimeout(resolve, 500))
  }
  console.log(JSON.stringify({
    body: await evaluate('document.body.innerText'),
    buttons: await evaluate(`[...document.querySelectorAll('.context-drawer button')].map((button) => {
      const rect = button.getBoundingClientRect();
      const hit = document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2);
      return { text: button.textContent, disabled: button.disabled, rect: { x: rect.x, y: rect.y, width: rect.width, height: rect.height }, hit: hit ? hit.outerHTML : null };
    })`),
    errors,
  }, null, 2))
  await screenshot('debug-context-1440', 1440, 900)
  socket.close()
  process.exit(0)
}
const workspace = await evaluate('window.astraDesktop.createWorkspace("QA 上下文")', apiContext)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`, apiContext)
const conversation = await evaluate('window.astraDesktop.newConversation()', apiContext)
await runPrompt('请只回复第一轮 OK，不要调用任何工具。', conversation.id, apiContext)

await click('button[aria-label="打开实时上下文管理"]')
await waitFor('Boolean(document.querySelector(".context-drawer .context-section"))')
let current = await snapshot(apiContext)
let context = current.conversations.find((item) => item.id === conversation.id).context
assert(context?.measuredAt && context.usedTokens > 0, 'Runtime token usage was not measured.')
assert(context.effectiveInputLimit > 0 && context.contextWindow > 0, 'Context limits are missing.')
assert(!context.includedFiles.length, 'A missing instruction file was incorrectly included.')
assert(await evaluate('document.querySelector(".context-drawer").textContent.includes("当前请求没有显式文件")'), 'Missing-file empty state is absent.')
assert(await evaluate('document.querySelector(".context-effort-select").classList.contains("ant-select-disabled")'), 'Reasoning control should be disabled when the catalog declares no efforts.')
await screenshot('context-drawer-empty-1440', 1440, 900)

await evaluate(`(() => {
  const input = document.querySelector('.context-instructions-input');
  const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set;
  setter.call(input, 'QA_CONTEXT_UI_RULE');
  input.dispatchEvent(new Event('input', { bubbles: true }));
})()`)
await evaluate('[...document.querySelectorAll(".context-drawer button")].find((button) => button.textContent.includes("保存指令")).click()')
await waitFor('document.body.textContent.includes("工作区指令已保存")')
await waitFor('Boolean(document.querySelector(".context-file.is-instruction"))')
await click('.context-drawer .ant-drawer-close')
await runPrompt('请只回复第二轮 OK，不要调用任何工具。', conversation.id, apiContext)
await click('button[aria-label="打开实时上下文管理"]')
await waitFor('Boolean(document.querySelector(".context-drawer .context-section"))')
current = await snapshot(apiContext)
context = current.conversations.find((item) => item.id === conversation.id).context
assert(context.includedFiles.includes('.astra/instructions.md'), 'Enabled instructions were not included in the current request files.')
assert(await evaluate('document.querySelectorAll(".context-file").length === 1'), 'Workspace instructions are duplicated in the included-files list.')
await evaluate('document.querySelector(".context-drawer .ant-drawer-body").scrollTop = document.querySelector(".context-drawer .ant-drawer-body").scrollHeight')

await evaluate('[...document.querySelectorAll(".context-drawer button")].find((button) => button.textContent.includes("手动压缩上下文") && button.getBoundingClientRect().width > 0).click()')
await waitFor('document.body.textContent.includes("手动压缩这个会话")')
await evaluate('[...document.querySelectorAll(".context-drawer button")].find((button) => button.textContent.replace(/\\s/g, "") === "确认压缩" && button.getBoundingClientRect().width > 0).click()')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.conversations.find((item) => item.id === ${JSON.stringify(conversation.id)})?.context?.lastCompactedAt)`, 120_000)
current = await snapshot(apiContext)
context = current.conversations.find((item) => item.id === conversation.id).context
assert(!context.usedTokens && !context.measuredAt, 'Compaction left stale measured usage in the drawer.')
await screenshot('context-drawer-compacted-1440', 1440, 900)

await click('.context-drawer .ant-drawer-close')
await runPrompt('请只回复第三轮 OK，不要调用任何工具。', conversation.id, apiContext)
await click('button[aria-label="打开实时上下文管理"]')
await waitFor('Boolean(document.querySelector(".context-drawer .context-section"))')
current = await snapshot(apiContext)
const refreshed = current.conversations.find((item) => item.id === conversation.id).context
assert(refreshed.measuredAt > context.lastCompactedAt, 'Runtime context did not refresh after compaction and a new turn.')
assert(refreshed.usedTokens > 0, 'Runtime usage is missing after compaction and a new turn.')

await evaluate('window.astraDesktop.updateSettings({ reasoningEffort: "low" }).catch((error) => error.message)', apiContext).then((message) => {
  assert(message.includes('未声明这个推理强度'), 'Unsupported reasoning effort was not rejected.')
})
await new Promise((resolve) => setTimeout(resolve, 4000))
await screenshot('context-drawer-active-1440', 1440, 900)
await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: false })
await screenshot('context-drawer-active-390', 390, 844)
const layout = await evaluate(`(() => {
  const drawer = document.querySelector('.context-drawer').getBoundingClientRect();
  return { bodyWidth: document.body.scrollWidth, viewportWidth: innerWidth, drawerLeft: drawer.left, drawerRight: drawer.right };
})()`)
assert(layout.bodyWidth <= layout.viewportWidth, 'Horizontal overflow detected at 390px.')
assert(layout.drawerLeft >= 0 && layout.drawerRight <= layout.viewportWidth, 'Context drawer exceeds the viewport.')
assert(errors.length === 0, `Renderer errors: ${JSON.stringify(errors)}`)

await writeFile(new URL('../test-evidence/context-management-result.json', import.meta.url), `${JSON.stringify({ refreshed, layout, errors }, null, 2)}\n`)
console.log(JSON.stringify({ measured: true, instructionsIncluded: true, compacted: true, refreshedAfterCompaction: true, layout, errors }, null, 2))
socket.close()
