import { sendSelectedMessage } from './cdp-navigation.mjs'
import { execFile } from 'node:child_process'
import { mkdir, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { promisify } from 'node:util'

const execute = promisify(execFile)
const port = process.env.CDP_PORT || '9331'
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

async function waitFor(expression, timeout = 20_000) {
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

function chatDocumentLink() {
  return `[...document.querySelectorAll('.assistant-message a')].find((link) => link.textContent.includes('验收文档'))`
}

async function openMenu(linkExpression) {
  await evaluate(`(() => {
    const link = ${linkExpression};
    if (!link) throw new Error('Link not found.');
    const bounds = link.getBoundingClientRect();
    link.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true, clientX: bounds.left + 8, clientY: bounds.top + 8 }));
  })()`)
  await waitFor('Boolean(document.querySelector(".markdown-link-menu-overlay .ant-dropdown-menu"))')
}

async function clickMenu(label) {
  await waitFor(`(() => {
    const item = [...document.querySelectorAll('.markdown-link-menu-overlay .ant-dropdown-menu-item')]
      .find((candidate) => candidate.textContent.trim() === ${JSON.stringify(label)} && candidate.getBoundingClientRect().width > 0);
    if (!item) return false;
    item.click();
    return true;
  })()`)
}

async function clipboard() {
  const { stdout } = await execute('/usr/bin/pbpaste')
  return stdout
}

async function pressKey(key, code, virtualKey, modifiers = 0) {
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key, code, windowsVirtualKeyCode: virtualKey, modifiers })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: virtualKey, modifiers })
}

await send('Runtime.enable')
await send('Page.enable')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
const apiContext = contexts.find((context) => context.isDefault)?.id
if (process.env.DEBUG_ONLY) {
  console.log(JSON.stringify({
    body: await evaluate('document.body.innerText'),
    active: await evaluate('document.activeElement?.outerHTML || null'),
    menuOpen: await evaluate('Boolean(document.querySelector(".markdown-link-menu-overlay .ant-dropdown-menu"))'),
    errors,
  }, null, 2))
  socket.close()
  process.exit(0)
}
const created = await evaluate('window.astraDesktop.createWorkspace("QA 文档")', apiContext)
const markdown = '# 验收文档\n\n[相关文档](./相关.md)\n\n[外部链接](https://example.com)\n\n[表格](./表格.xlsx)\n\n[越界文档](../outside.md)\n'
await writeFile(path.join(created.path, '验收文档.md'), markdown)
await writeFile(path.join(created.path, '相关.md'), '# 相关文档\n')
await writeFile(path.join(created.path, '表格.xlsx'), 'binary fixture')
await writeFile(path.join(path.dirname(created.path), 'outside.md'), 'outside fixture')
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(created.id)})`, apiContext)
const conversation = await evaluate('window.astraDesktop.newConversation()', apiContext)
await sendSelectedMessage((expression) => evaluate(expression, apiContext), "请只回复下面这一行，不要调用任何工具，也不要添加其他文字：\\n[下载《验收文档》](./验收文档.md)")
await waitFor(`Boolean(${chatDocumentLink()})`, 90_000)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => !value.runningConversationIds.includes(${JSON.stringify(conversation.id)}))`, 90_000)

await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
await openMenu(chatDocumentLink())
const localMenu = await evaluate('document.querySelector(".markdown-link-menu-overlay").textContent')
for (const label of ['打开文件', '在 Preview 中打开', '打开方式', '另存为…', '复制路径', '复制文件内容', '在 Finder 中显示']) {
  assert(localMenu.includes(label), `Missing local document menu item: ${label}`)
}
await screenshot('document-link-menu-1440', 1440, 900)
await clickMenu('复制路径')
await new Promise((resolve) => setTimeout(resolve, 250))
assert(await clipboard() === path.join(created.path, '验收文档.md'), 'Copy path did not use the resolved workspace path.')

await openMenu(chatDocumentLink())
await clickMenu('复制文件内容')
await new Promise((resolve) => setTimeout(resolve, 250))
assert(await clipboard() === markdown, 'Copy file content did not return the document text.')

await send('Page.bringToFront')
await evaluate(`(${chatDocumentLink()}).focus()`)
await pressKey('F10', 'F10', 121, 8)
await waitFor('Boolean(document.querySelector(".markdown-link-menu-overlay .ant-dropdown-menu"))')
await pressKey('Escape', 'Escape', 27)
await new Promise((resolve) => setTimeout(resolve, 300))
assert(await evaluate(`document.activeElement === ${chatDocumentLink()}`), 'Focus did not return to the document link.')

await evaluate(`(${chatDocumentLink()}).click()`)
await waitFor('document.querySelector(".document-panel .document-heading strong")?.textContent === "验收文档.md"')
assert(await evaluate('Boolean(document.querySelector(".document-panel button[aria-label=\\"另存为\\"]"))'), 'Document toolbar is missing Save As.')

const externalLink = 'document.querySelector(".document-panel a[href=\\"https://example.com\\"]")'
await openMenu(externalLink)
const externalMenu = await evaluate('document.querySelector(".markdown-link-menu-overlay").textContent')
for (const label of ['打开链接', '在内置浏览器中打开', '复制链接地址']) assert(externalMenu.includes(label), `Missing external link action: ${label}`)
await new Promise((resolve) => setTimeout(resolve, 4000))
await screenshot('document-external-menu-1440', 1440, 900)
await clickMenu('复制链接地址')
await new Promise((resolve) => setTimeout(resolve, 250))
assert(await clipboard() === 'https://example.com', 'Copy link address failed.')

const spreadsheetLink = '[...document.querySelectorAll(".document-panel a")].find((link) => link.textContent.trim() === "表格")'
await openMenu(spreadsheetLink)
assert(await evaluate('[...document.querySelectorAll(".markdown-link-menu-overlay .ant-dropdown-menu-item")].find((item) => item.textContent.includes("复制文件内容")).classList.contains("ant-dropdown-menu-item-disabled")'), 'Binary copy-content action should be disabled.')
await pressKey('Escape', 'Escape', 27)

const outsideLink = 'document.querySelector(".document-panel a[href=\\"../outside.md\\"]")'
await openMenu(outsideLink)
await clickMenu('复制文件内容')
await waitFor('document.body.textContent.includes("只能预览当前工作区内的文档")')

await new Promise((resolve) => setTimeout(resolve, 4000))
await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: false })
const relatedLink = '[...document.querySelectorAll(".document-panel a")].find((link) => link.textContent.trim() === "相关文档")'
await openMenu(relatedLink)
await screenshot('document-link-menu-390', 390, 844)
const layout = await evaluate(`(() => {
  const menu = document.querySelector('.markdown-link-menu-overlay').getBoundingClientRect();
  return { bodyWidth: document.body.scrollWidth, viewportWidth: innerWidth, menuLeft: menu.left, menuRight: menu.right };
})()`)
assert(layout.bodyWidth <= layout.viewportWidth, 'Horizontal overflow detected at 390px.')
assert(layout.menuLeft >= 0 && layout.menuRight <= layout.viewportWidth, 'Link menu exceeds the mobile viewport.')
assert(errors.length === 0, `Renderer errors: ${JSON.stringify(errors)}`)

await writeFile(new URL('../test-evidence/document-link-result.json', import.meta.url), `${JSON.stringify({ layout, errors }, null, 2)}\n`)
console.log(JSON.stringify({ copyPath: true, copyContent: true, copyExternal: true, outsideBlocked: true, layout, errors }, null, 2))
socket.close()
