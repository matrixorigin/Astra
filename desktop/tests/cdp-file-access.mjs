import { mkdir, writeFile } from 'node:fs/promises'

const port = process.env.CDP_PORT || '9337'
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

async function waitFor(expression, timeout = 30_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}

async function viewport(width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
}

async function screenshot(name) {
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/file-access-screenshots/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

async function layout(selector) {
  return evaluate(`(() => {
    const element = document.querySelector(${JSON.stringify(selector)});
    if (!element) return null;
    const rect = element.getBoundingClientRect();
    const buttons = [...element.querySelectorAll('button')].map((button) => {
      const bounds = button.getBoundingClientRect();
      return { text: button.textContent.trim(), disabled: button.disabled, width: bounds.width, within: bounds.left >= 0 && bounds.right <= innerWidth };
    });
    return {
      viewport: [innerWidth, innerHeight],
      withinViewport: rect.left >= 0 && rect.top >= 0 && rect.right <= innerWidth && rect.bottom <= innerHeight,
      rootOverflow: document.documentElement.scrollWidth > innerWidth,
      buttons,
      text: element.innerText,
    };
  })()`)
}

await mkdir(new URL('../test-evidence/file-access-screenshots/', import.meta.url), { recursive: true })
await send('Runtime.enable')
await send('Page.enable')
await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)')
const initial = await evaluate('window.astraDesktop.getSnapshot()')
if (!initial.fileAccess.supported || !initial.fileAccess.showGuide) throw new Error('Fresh install did not show the file access guide.')
if (initial.workspaces.some((workspace) => workspace.path.split('/').includes('Documents'))) throw new Error('Fresh install selected a protected Documents workspace before consent.')
await waitFor('Boolean(document.querySelector(".file-access-guide-modal")?.getClientRects().length)')

await viewport(1440, 900)
const desktopGuide = await layout('.file-access-guide-modal')
await screenshot('file-access-guide-1440')
await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9 })
await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9 })
const keyboardFocus = await evaluate('document.activeElement?.textContent?.trim() || document.activeElement?.getAttribute("aria-label") || document.activeElement?.tagName')

await viewport(390, 844)
const narrowGuide = await layout('.file-access-guide-modal')
await screenshot('file-access-guide-390')
await evaluate('document.querySelector(".file-access-dismiss").click()')
await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => !snapshot.fileAccess.showGuide)')
await waitFor('!document.querySelector(".file-access-guide-modal")?.checkVisibility()')
const dismissed = await evaluate('window.astraDesktop.getSnapshot()')
if (dismissed.fileAccess.showGuide) throw new Error('Dismissing the guide did not persist in the snapshot.')

await viewport(1440, 900)
await evaluate('document.querySelector(".account-row").click()')
await waitFor('Boolean(document.querySelector(".ant-drawer-open .file-access-control"))')
await waitFor('!document.querySelector(".ant-drawer-open .file-access-actions .ant-btn-loading")')
await evaluate('document.querySelector(".ant-drawer-open .file-access-control").closest(".settings-section").scrollIntoView({ block: "start" })')
await new Promise((resolve) => setTimeout(resolve, 250))
const desktopSettings = await layout('.ant-drawer-open .file-access-control')
await screenshot('file-access-settings-1440')

await viewport(390, 844)
await evaluate('document.querySelector(".ant-drawer-open .file-access-control").closest(".settings-section").scrollIntoView({ block: "start" })')
await new Promise((resolve) => setTimeout(resolve, 250))
const narrowSettings = await layout('.ant-drawer-open .file-access-control')
await screenshot('file-access-settings-390')

await send('Page.reload', { ignoreCache: true })
await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)')
await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => !snapshot.fileAccess.showGuide)')
const reloaded = await evaluate('window.astraDesktop.getSnapshot()')
const result = {
  initial: { fileAccess: initial.fileAccess, workspacePathsOutsideDocuments: true },
  dismissed: dismissed.fileAccess,
  reloaded: reloaded.fileAccess,
  keyboardFocus,
  layouts: { desktopGuide, narrowGuide, desktopSettings, narrowSettings },
  errors,
}
await writeFile(new URL('../test-evidence/file-access-screenshots/result.json', import.meta.url), `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
if (errors.length) process.exitCode = 1
